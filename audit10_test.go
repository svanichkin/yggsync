package yggsync

import (
	"context"
	"errors"
	"maps"
	"net"
	"sync"
	"testing"
	"time"
)

// losing is a source that knows that it has lost what it had.
type losing struct {
	*memory
	mu   sync.Mutex
	lost bool // until what was known of it is forgotten
	had  func() int
	bad  bool // it says so whatever is done
}

func (l *losing) List(ctx context.Context) ([]Item, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.bad || l.lost && l.had() > 0 {
		return nil, ErrLost
	}
	l.lost = false
	return l.memory.List(ctx)
}

func (l *losing) Stat(key string) (Item, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lost {
		return Item{}, ErrAway
	}
	return l.memory.Stat(key)
}

func (l *losing) lose() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.memory.mu.Lock()
	defer l.memory.mu.Unlock()
	clear(l.items)
	l.lost = true
}

func loser(t *testing.T, name string) (*device, *losing) {
	d := newDevice(t, name, Options{})
	l := &losing{memory: d.src}
	l.had = func() int { return len(d.Items("c")) }
	d.as = func(*memory) Source { return l }
	d.restart()
	return d, l
}

// What a source has lost comes back from the others, over the connection there is, and
// nothing is deleted anywhere, though several look at a time.
func TestLostComesBack(t *testing.T) {
	for _, name := range []string{"A", "Z"} { // the lower address, and the higher
		t.Run(name, func(t *testing.T) {
			a, l := loser(t, name)
			b := newDevice(t, "M", Options{})
			together(a, b)
			a.put("x", "1")
			b.put("y", "2")
			settle(t, []*device{a, b})
			all := map[string]string{"x": "|1", "y": "|2"}

			x, y := net.Pipe()
			ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
			defer stop()
			sa, sb := a.Connect(ctx, x, b.Address()), b.Connect(ctx, y, a.Address())
			defer sa.Close()
			defer sb.Close()
			ok(t, sa.Sync(ctx))
			for range 20 {
				l.lose()
				var wg sync.WaitGroup
				for range 4 {
					wg.Go(func() {
						if err := a.Scan(ctx, "c"); err != nil {
							t.Error(err)
						}
					})
					wg.Go(func() { _ = sa.Pull(ctx) })
					wg.Go(func() { _ = sb.Pull(ctx) })
				}
				wg.Wait()
				a.scan()
				ok(t, sa.Sync(ctx), sb.Sync(ctx))
				if !maps.Equal(a.src.all(), all) || !maps.Equal(b.src.all(), all) {
					t.Fatal(a.src.all(), b.src.all())
				}
			}
			a.restart()
			a.scan()
			b.put("x", "3") // and it goes on
			a.put("y", "4")
			settle(t, []*device{a, b})
			all = map[string]string{"x": "|3", "y": "|4"}
			if !maps.Equal(a.src.all(), all) || !maps.Equal(b.src.all(), all) {
				t.Fatal(a.src.all(), b.src.all())
			}
			checkHistory(t, a)
		})
	}
}

// One that says so for ever is not asked for ever.
func TestLostForEver(t *testing.T) {
	a, l := loser(t, "A")
	a.put("x", "1")
	l.bad = true
	if err := a.Scan(t.Context(), "c"); !errors.Is(err, ErrLost) || !a.Waiting("c") {
		t.Fatal(err)
	}
	l.bad = false
	a.scan()
	if a.Waiting("c") || len(a.Items("c")) != 1 {
		t.Fatal(a.Items("c"))
	}
}

// Flush is an error for what is not shared.
func TestFlushOfShared(t *testing.T) {
	a := newDevice(t, "A", Options{})
	ok(t, a.Flush("c"))
	if err := a.Flush("none"); err == nil || errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	ok(t, a.Close())
	if err := a.Flush("c"); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// What is lost is so on the disk too: opened again, the node does not know of it.
func TestLostOnDisk(t *testing.T) {
	a, l := loser(t, "A")
	a.put("x", "1")
	l.lose()
	a.scan()
	a.restart()
	if all := a.Items("c"); len(all) != 0 {
		t.Fatal(all)
	}
}

// While the side that lost is put beside, and until the conflict is settled, Settled waits.
func TestSettledWaits(t *testing.T) {
	a := newDevice(t, "A", Options{})
	b := newDevice(t, "Z", Options{})
	if a.Address() > b.Address() { // the lower settles
		a, b = b, a
	}
	together(a, b)
	b.put("x", "earlier")
	a.put("x", "later")
	a.src.write("x", "later", a.clock().Add(time.Minute))
	a.scan()
	writers := make(chan int, 1)
	a.src.fail = func(key string) error {
		if key == "x" {
			return nil
		}
		over, stop := context.WithCancel(t.Context())
		stop()
		if err := a.Settled(over, "c", "x"); !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
		go func() {
			err := a.Settled(t.Context(), "c", "x")
			if err != nil {
				t.Error(err)
			}
			writers <- len(a.versionOf("x"))
		}()
		time.Sleep(30 * time.Millisecond)
		return nil
	}
	if _, err := meet(a, b, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-writers:
		if n != 2 {
			t.Fatal("not settled: of so many writers ", n)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("nothing was put beside, or it waits still")
	}
	ok(t, a.Settled(t.Context(), "c", "x"))
	if a.Settled(t.Context(), "none", "x") == nil {
		t.Fatal("not shared")
	}
}

func (d *device) versionOf(key string) Version {
	c := d.collection("c")
	c.mu.Lock()
	defer c.unlock()
	return c.idx.entries[key].Version
}
