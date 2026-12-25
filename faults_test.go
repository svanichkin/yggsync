package yggsync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/internal/disk"
)

// failing is a source whose calls fail now and then.
type failing struct {
	*memory
	f *fault
}

type fault struct {
	mu   sync.Mutex
	r    *rand.Rand
	one  int // in so many calls; 0: none
	hits int
}

var errBroken = errors.New("broken")

func (f *fault) next() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.one == 0 || f.r.IntN(f.one) != 0 {
		return nil
	}
	f.hits++
	return []error{errBroken, ErrAway, ErrChanged, fmt.Errorf("%w: once", errBroken)}[f.r.IntN(4)]
}

func (f *fault) set(one int) { f.mu.Lock(); f.one = one; f.mu.Unlock() }

func (s failing) List(ctx context.Context) ([]Item, error) {
	if err := s.f.next(); err != nil {
		return nil, err
	}
	return s.memory.List(ctx)
}

func (s failing) Stat(key string) (Item, error) {
	if err := s.f.next(); err != nil {
		return Item{}, err
	}
	return s.memory.Stat(key)
}

type failingContent struct {
	Content
	f *fault
}

func (c failingContent) ReadAt(b []byte, at int64) (int, error) {
	if err := c.f.next(); err != nil {
		return 0, err
	}
	return c.Content.ReadAt(b, at)
}

func (s failing) Open(key string) (Content, error) {
	if err := s.f.next(); err != nil {
		return nil, err
	}
	c, err := s.memory.Open(key)
	return failingContent{c, s.f}, err
}

func (s failing) Put(it Item, r io.Reader, old string) (Item, error) {
	if err := s.f.next(); err != nil {
		return Item{}, err
	}
	return s.memory.Put(it, r, old)
}

func (s failing) Remove(key, old string) error {
	if err := s.f.next(); err != nil {
		return err
	}
	return s.memory.Remove(key, old)
}

func (s failing) Flush() error { return s.f.next() }

// TestFaults: any call of the source and any wait for the disk may fail, at any
// time: nothing is lost or deleted by it, and once it is over all come to be
// the same.
func TestFaults(t *testing.T) {
	was := disk.Sync
	defer func() { disk.Sync = was }()
	hits := 0
	runs := uint64(60)
	if testing.Short() {
		runs = 12
	}
	for seed := range runs {
		f := &fault{r: rand.New(rand.NewPCG(seed, 3))}
		disk.Sync = func(*os.File) error { return f.next() }
		r := rand.New(rand.NewPCG(seed, 4))
		opts := Options{Conflict: Conflict(seed % 2)}
		if seed%3 == 0 {
			opts.Merge = func(_ string, _, a, b []byte) ([]byte, error) {
				if string(a) > string(b) {
					a, b = b, a
				}
				return fmt.Appendf(nil, "%s+%s", a, b), nil
			}
		}
		var ds []*device
		for _, name := range []string{"A", "B", "C"} {
			d := newDevice(t, name, opts)
			d.as = func(m *memory) Source { return failing{m, f} }
			d.restart()
			ds = append(ds, d)
		}
		together(ds...)
		for step := range 40 {
			f.set(4 + r.IntN(20))
			d := ds[r.IntN(3)]
			k := fmt.Sprint("k", r.IntN(4))
			switch r.IntN(6) {
			case 0, 1, 2:
				d.src.write(k, fmt.Sprint(step), d.clock())
			case 3:
				d.src.delete(k)
			default:
				if o := ds[r.IntN(3)]; o != d {
					_, _ = meet(d, o, 0)
				}
			}
			_ = d.Scan(context.Background(), "c")
			_ = d.Changed(context.Background(), "c", k)
			_ = d.Trim()
			_ = d.Verify(context.Background())
			_ = d.Mend(context.Background(), 0)
		}
		f.set(0)
		hits += f.hits
		for range 2 {
			for _, d := range ds {
				d.scan()
			}
			for _, d := range ds {
				_ = d.Mend(context.Background(), 0) // what was taken for damaged is whole
			}
		}
		settle(t, ds)
		x := ds[0].src.all()
		for _, d := range ds[1:] {
			if y := d.src.all(); !maps.Equal(x, y) {
				t.Fatal(seed, x, y)
			}
		}
		for _, d := range ds {
			if err := d.Verify(context.Background()); err != nil {
				t.Fatal(seed, err)
			}
			checkHistory(t, d)
			d.Node.Close()
		}
	}
	if hits < 15*int(runs) {
		t.Fatal("few faults: ", hits)
	}
}

// TestOpenFails: what is wrong with the node's folder is said, and holds
// nothing: mended, it opens.
func TestOpenFails(t *testing.T) {
	a := newDevice(t, "A", Options{})
	a.put("k", "1")
	a.Node.Close()
	for _, p := range []string{"device.json", "journal.jsonl", "index", "tmp", "lock"} {
		at := filepath.Join(a.cfg.Dir, p)
		fi, err := os.Stat(at)
		if err == nil {
			err = os.Rename(at, at+"-was")
		}
		if err == nil && fi.IsDir() {
			err = os.WriteFile(at, nil, 0o600)
		} else if err == nil {
			err = os.Mkdir(at, 0o700)
		}
		if err != nil {
			t.Fatal(err)
		}
		if n, err := Open(a.cfg); err == nil {
			n.Close()
			t.Fatalf("%s is another thing, and it opens", p)
		}
		if err := errors.Join(os.Remove(at), os.Rename(at+"-was", at)); err != nil {
			t.Fatal(err)
		}
	}
	// An index that cannot be read stops that collection alone.
	at := filepath.Join(a.cfg.Dir, "index", short("c")+".jsonl")
	if err := errors.Join(os.Rename(at, at+"-was"), os.Mkdir(at, 0o700)); err != nil {
		t.Fatal(err)
	}
	n, err := Open(a.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if n.Share("c", a.src, Options{}) == nil || n.Share("c", a.src, Options{Anew: true}) != nil {
		t.Fatal("it is shared")
	}
	if n.Share("c", a.src, Options{}) == nil || n.Share("", a.src, Options{}) == nil {
		t.Fatal("shared twice, or with no name")
	}
	n.Close()
	// Broken, not another thing.
	if err := os.WriteFile(filepath.Join(a.cfg.Dir, "device.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(a.cfg); err == nil {
		t.Fatal("a broken device.json")
	}
	if err := os.WriteFile(filepath.Join(a.cfg.Dir, "device.json"), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(a.cfg.Dir, "tmp", "left")
	if err := errors.Join(os.WriteFile(old, nil, 0o600), os.Chtimes(old, time.Time{}, time.Now().Add(-2*partLife))); err != nil {
		t.Fatal(err)
	}
	a.open()
	if _, err := os.Stat(old); err == nil {
		t.Fatal("a download left for long is there")
	}
	a.cfg.Key = a.cfg.Key[:5]
	a.cfg.Dir = t.TempDir()
	if _, err := Open(a.cfg); err == nil {
		t.Fatal("half of a key")
	}
}

// TestNotShared: what is asked of a collection there is none of, or of one
// closed.
func TestNotShared(t *testing.T) {
	ctx := context.Background()
	a := newDevice(t, "A", Options{})
	a.put("k", "1")
	if _, ok := a.Item("none", "k"); ok {
		t.Fatal()
	}
	if _, ok := a.Item("c", "none"); ok || a.Items("none") != nil || a.Status("none") != nil || a.Copies("none", "k") != nil || a.Copies("c", "none") != nil {
		t.Fatal()
	}
	if a.Changed(ctx, "none", "k") == nil || a.Scan(ctx, "none") == nil || a.Waiting("none") {
		t.Fatal()
	}
	c := a.collection("c")
	a.Node.Close()
	a.src.write("k", "2", a.clock())
	if err := a.look(ctx, c, []string{"k"}, true); !errors.Is(err, errClosed) {
		t.Fatal(err)
	}
	gone, stop := context.WithCancel(ctx)
	stop()
	a.open()
	if err := a.Changed(gone, "c", "k"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// TestLiar: a peer whose index does not go on, or that gives no true answer,
// holds nobody.
func TestLiar(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	hello := (&Session{node: b.Node}).hello()
	b.put("k", "one")
	true1, err := b.page(b.collection("c"), indexAsk{Collection: "c"})
	if err != nil {
		t.Fatal(err)
	}
	for name, index := range map[string]any{
		"goes on for ever": indexPage{Epoch: "1", More: true}, "is no index": 5, "gives other pieces": true1,
	} {
		x, y := net.Pipe()
		s := a.Connect(context.Background(), x, b.Address())
		r := newRPC(y)
		r.handle = func(_ context.Context, method string, _ json.RawMessage) (any, error) {
			switch method {
			case "hello":
				return hello, nil
			case "get":
				return []byte("other, and long"), nil
			}
			return index, nil
		}
		go func() { _ = r.run(context.Background()) }()
		ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		if err := s.Pull(ctx); err == nil || ctx.Err() != nil {
			t.Fatal(name, err)
		}
		stop()
		s.Close()
		y.Close()
	}
	want(t, a, map[string]string{})
	mustMeet(t, a, b)
	want(t, a, map[string]string{"k": "one"})
}
