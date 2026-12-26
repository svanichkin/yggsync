package kv

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/sourcetest"
)

// Changed on two devices, or three, at one and the same time, by a store that keeps
// seconds say, each that is not in place waits.
func TestAskOfOneMoment(t *testing.T) {
	at := time.UnixMilli(1_800_000_000_000)
	for _, step := range []time.Duration{0, time.Millisecond} {
		for n := 2; n <= 3; n++ {
			t.Run(fmt.Sprint(step, n), func(t *testing.T) {
				var all []shared
				for i := range n {
					m := newTimed()
					must(t, m.SetAt("k", []byte{'a' + byte(i)}, at.Add(time.Duration(i)*step)))
					x := sourcetest.Node(t, string(rune('a'+i)))
					for _, o := range all {
						must(t, x.Add(o.n.Address()), o.n.Add(x.Address()))
					}
					s, err := Share(x, "test", m, Options{Conflict: Ask})
					must(t, err)
					t.Cleanup(func() { s.Close() })
					all = append(all, shared{m.app, s, x})
				}
				for range 3 {
					for i := range all {
						for j := range i {
							meet(t, all[i], all[j])
						}
					}
				}
				for _, s := range all {
					seen := map[string]bool{s.all()["k"]: true}
					for _, c := range waiting(t, s) {
						if c.Key != "k" {
							t.Error("of ", c.Key)
						}
						seen[string(c.Earlier)] = true
					}
					if len(seen) != n {
						t.Error(seen, s.all())
					}
				}
			})
		}
	}
}

// Resolve may be called from Config.OnChange, that tells of the conflict.
func TestResolveInOnChange(t *testing.T) {
	var ss [2]shared
	var done atomic.Int32
	for i := range ss {
		seed := sha256.Sum256([]byte{byte(i)})
		key := ed25519.NewKeyFromSeed(seed[:])
		n, err := yggsync.Open(yggsync.Config{Dir: t.TempDir(), Key: key, Address: yggsync.AddressOf(key.Public().(ed25519.PublicKey)), OnChange: func(string, string) {
			all, err := ss[i].Conflicts()
			if err != nil {
				t.Error(err)
			}
			for _, c := range all {
				if err := ss[i].Resolve(c, Later); err != nil {
					t.Error(err)
				}
				done.Add(1)
			}
		}})
		must(t, err)
		t.Cleanup(func() { n.Close() })
		ss[i] = share(t, n, newApp(), Options{Conflict: Ask})
	}
	a, b := ss[0], ss[1]
	must(t, a.n.Add(b.n.Address()), b.n.Add(a.n.Address()))
	ended := make(chan bool)
	go func() {
		defer close(ended)
		apart(t, a, b)
		apart(t, b, a)
	}()
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("it waits for itself")
	}
	if done.Load() == 0 || len(waiting(t, a))+len(waiting(t, b)) != 0 {
		t.Fatal(done.Load(), a.all(), b.all())
	}
}

// What the Resolver had no answer to it is not asked again, until one of the two is
// another; and after Close it is asked of nothing more.
func TestResolverAskedOnce(t *testing.T) {
	x, y := sourcetest.Node(t, "a"), sourcetest.Node(t, "b")
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	a, b := share(t, x, newApp(), Options{Conflict: Ask}), share(t, y, newApp(), Options{Conflict: Ask})
	for _, k := range []string{"k1", "k2", "k3"} {
		a.put(t, k, "earlier")
		time.Sleep(3 * time.Millisecond)
		b.put(t, k, "later")
	}
	meet(t, a, b)
	must(t, a.Close())
	var asked atomic.Int32
	in := make(chan bool, 9)
	s, err := Share(x, "test", a.app, Options{Resolver: func(ctx context.Context, _ string, _, _ []byte) ([]byte, error) {
		asked.Add(1)
		in <- true
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	must(t, err)
	<-in
	must(t, s.Close())
	if n := asked.Load(); n != 1 {
		t.Fatal("asked after Close: ", n)
	}
	asked.Store(0)
	a = share(t, x, a.app, Options{Resolver: func(_ context.Context, _ string, _, _ []byte) ([]byte, error) {
		asked.Add(1)
		return nil, errors.New("no")
	}})
	eventually(t, "not asked", func() bool { return asked.Load() == 3 })
	a.put(t, "n", "earlier")
	time.Sleep(3 * time.Millisecond)
	b.put(t, "n", "later")
	meet(t, a, b)
	eventually(t, "not asked of the new one", func() bool { return asked.Load() >= 4 })
	time.Sleep(30 * time.Millisecond)
	if n := asked.Load(); n != 4 {
		t.Fatal("asked again: ", n)
	}
	a.put(t, "k1", "another")
	a.src.unsolved.Ask()
	eventually(t, "it is another now", func() bool { return asked.Load() == 5 })
}

// There, of a store that is written to by the app: when it is back it is looked through first;
// after Close one that is back empty is not to be written to.
func TestThere(t *testing.T) {
	ctx := t.Context()
	a, b := two(t, Options{})
	a.put(t, "k", "1")
	meet(t, a, b)
	must(t, a.There(ctx))
	a.fail(yggsync.ErrAway)
	_ = a.Scan(ctx)
	if err := a.There(ctx); !errors.Is(err, yggsync.ErrAway) {
		t.Fatal(err)
	}
	a.back(map[string]string{})
	must(t, a.There(ctx)) // it is known to be lost
	meet(t, a, b)
	want(t, a, map[string]string{"k": "1"})

	a.fail(yggsync.ErrAway)
	a.Changed("k")
	eventually(t, "not away", func() bool { return a.n.Waiting("test") })
	_ = a.Close()
	if err := a.There(ctx); !errors.Is(err, yggsync.ErrAway) {
		t.Fatal(err)
	}
	was := maps.Clone(a.all())
	a.back(map[string]string{})
	if err := a.There(ctx); !errors.Is(err, yggsync.ErrLost) {
		t.Fatal(err)
	}
	a.back(was)
	must(t, a.There(ctx))
}

// Scan of a Store that was closed is not one of the store shared since by that name.
func TestScanAfterClose(t *testing.T) {
	a, b := two(t, Options{})
	was := a.Store
	must(t, was.Close())
	a = share(t, a.n, newApp(), Options{})
	must(t, a.Set("draft", []byte("not told of yet")))
	if err := was.Scan(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	meet(t, a, b)
	want(t, b, map[string]string{})
}

// Two Resolvers with two answers, given apart: one stays, and nobody is asked of the two.
func TestTwoResolvers(t *testing.T) {
	var asked atomic.Int32
	goOn := make(chan struct{})
	by := func(who string) Options {
		return Options{Resolver: func(_ context.Context, _ string, now, earlier []byte) ([]byte, error) {
			asked.Add(1)
			<-goOn
			return []byte(who + string(now) + string(earlier)), nil
		}}
	}
	x, y := sourcetest.Node(t, "a"), sourcetest.Node(t, "b")
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	a, b := share(t, x, newApp(), by("a ")), share(t, y, newApp(), by("b "))
	apart(t, a, b)
	eventually(t, "not asked on both", func() bool { return asked.Load() == 2 })
	close(goOn)
	solved(t, a, b)
	meet(t, a, b)
	if all := a.all(); len(all) != 1 || !maps.Equal(all, b.all()) || asked.Load() != 2 {
		t.Fatal(all, b.all(), asked.Load())
	}
}

// With its answer in place, and the value that waited there still, for the program was
// killed between the two, the Resolver is not asked again.
func TestAnsweredInPart(t *testing.T) {
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b)
	c := waiting(t, a)[0]
	now, _ := a.n.Item("test", "k")
	waits, _ := a.n.Item("test", c.at)
	must(t, a.Set("k", []byte("answer")))
	it, err := item("k", []byte("answer"))
	must(t, err, a.n.Answered(t.Context(), "test", it, [2]string{now.ID, waits.ID}))
	a.opts.Resolver = func(context.Context, string, []byte, []byte) ([]byte, error) {
		t.Error("asked")
		return nil, errors.New("no")
	}
	must(t, a.answer(t.Context(), c))
	want(t, a, map[string]string{"k": "answer"})
}

// Two pairs come to one conflict, not having met; a Resolver on one device answers it once,
// for all, and nothing waits anywhere.
func TestAnsweredForAll(t *testing.T) {
	var asked atomic.Int32
	var ds []shared
	for i := range 4 {
		o := Options{Conflict: Ask}
		if i == 0 {
			o = Options{Resolver: func(context.Context, string, []byte, []byte) ([]byte, error) {
				asked.Add(1)
				return []byte("answer"), nil
			}}
		}
		s := share(t, sourcetest.Node(t, string(rune('a'+i))), newApp(), o)
		for _, d := range ds {
			must(t, s.n.Add(d.n.Address()), d.n.Add(s.n.Address()))
		}
		ds = append(ds, s)
	}
	a, b, c, d := ds[0], ds[1], ds[2], ds[3]
	a.put(t, "k", "one")
	meet(t, a, c)
	time.Sleep(3 * time.Millisecond)
	b.put(t, "k", "two")
	meet(t, b, d)
	meet(t, c, d)
	meet(t, a, b)
	solved(t, a)
	for range 3 {
		for i := range ds {
			for j := range i {
				meet(t, ds[i], ds[j])
			}
		}
		solved(t, a)
	}
	for _, s := range ds {
		want(t, s, map[string]string{"k": "answer"})
	}
	if n := asked.Load(); n != 1 {
		t.Fatal("asked ", n)
	}
}
