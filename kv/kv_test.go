package kv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/disk"
	"github.com/svanichkin/yggsync/sourcetest"
)

func TestMain(m *testing.M) {
	disk.Sync = func(*os.File) error { return nil } // slow, and no power goes here
	os.Exit(m.Run())
}

// app is an app's store: a map.
type app struct {
	mu      sync.Mutex
	vals    map[string]string
	err     error            // of everything
	onSet   func(key string) // called by Set, as an app's may
	between func()           // called after Get, once
}

func newSource(kv KV, lock sync.Locker) source {
	s := source{kv: kv, lock: lock, times: &times{at: map[string]timeOf{}, awaited: map[string]bool{}}, unsolved: make(chan struct{}, 1), ready: new(atomic.Bool), unasked: new(atomic.Bool)}
	s.ready.Store(true)
	return s
}

func newApp() *app { return &app{vals: map[string]string{}} }

func (a *app) Get(key string) ([]byte, bool, error) {
	a.mu.Lock()
	v, ok := a.vals[key]
	f, err := a.between, a.err
	a.between = nil
	a.mu.Unlock()
	if f != nil {
		f()
	}
	return []byte(v), ok && err == nil, err
}

func (a *app) Set(key string, value []byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err == nil {
		a.vals[key] = string(value)
		if a.onSet != nil {
			a.onSet(key)
		}
	}
	return a.err
}

func (a *app) Delete(key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err == nil {
		delete(a.vals, key)
	}
	return a.err
}

func (a *app) Keys() ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Collect(maps.Keys(a.vals)), a.err
}

func (a *app) fail(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.err = err
}

func (a *app) all() map[string]string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return maps.Clone(a.vals)
}

type shared struct {
	*app
	*Store
	n *yggsync.Node
}

func share(t *testing.T, n *yggsync.Node, a *app, opts Options) shared {
	t.Helper()
	s, err := Share(n, "test", a, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return shared{a, s, n}
}

// put is a change of the app's own.
func (s shared) put(t *testing.T, key, value string) {
	t.Helper()
	must(t, s.Set(key, []byte(value)), s.Scan(t.Context()))
}

func (s shared) del(t *testing.T, key string) {
	t.Helper()
	must(t, s.Delete(key), s.Scan(t.Context()))
}

func must(t *testing.T, errs ...error) {
	t.Helper()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

func want(t *testing.T, s shared, items map[string]string) {
	t.Helper()
	if got := s.all(); !maps.Equal(got, items) {
		t.Fatalf("has %v, not %v", got, items)
	}
}

func two(t *testing.T, opts Options) (a, b shared) {
	x, y := sourcetest.Node(t, "a"), sourcetest.Node(t, "b")
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	return share(t, x, newApp(), opts), share(t, y, newApp(), opts)
}

func TestSource(t *testing.T) {
	sourcetest.Limit(t, MaxValue, func(t *testing.T) yggsync.Source { return newSource(newApp(), new(sync.Mutex)) })
}

func TestSynced(t *testing.T) {
	a, b := two(t, Options{})
	a.put(t, "k", "one")
	a.put(t, "empty", "")
	a.put(t, "text", "Привет\nмир")
	sourcetest.Exchange(t, a.n, b.n)
	want(t, b, map[string]string{"k": "one", "empty": "", "text": "Привет\nмир"})
	b.del(t, "k")
	b.del(t, "text")
	sourcetest.Exchange(t, a.n, b.n)
	want(t, a, map[string]string{"empty": ""})
	// Changed apart: the later one, and no copy.
	a.put(t, "c", "earlier")
	time.Sleep(5 * time.Millisecond)
	b.put(t, "c", "later")
	sourcetest.Exchange(t, a.n, b.n)
	want(t, a, map[string]string{"empty": "", "c": "later"})
	want(t, b, map[string]string{"empty": "", "c": "later"})
}

// TestChanged: told of from the store's own Set, that the core calls too.
func TestChanged(t *testing.T) {
	a, b := two(t, Options{})
	a.onSet = func(key string) { a.Changed(key) }
	b.onSet = func(key string) { b.Changed(key) }
	must(t, a.Set("k", []byte("one")))
	for end := time.Now().Add(5 * time.Second); len(a.n.Items("test")) == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("not looked at")
		}
	}
	sourcetest.Exchange(t, a.n, b.n)
	want(t, b, map[string]string{"k": "one"})
	before := fmt.Sprint(a.n.Items("test"))
	must(t, a.Set("k", []byte("one")), a.Scan(t.Context()))
	if fmt.Sprint(a.n.Items("test")) != before {
		t.Fatal("the same value is no change")
	}
}

// TestOpenedAgain: what was changed while it was not shared is found, and the
// rest is not taken for new.
func TestOpenedAgain(t *testing.T) {
	a, b := two(t, Options{})
	a.put(t, "same", "1")
	a.put(t, "other", "1")
	a.put(t, "gone", "1")
	sourcetest.Exchange(t, a.n, b.n)
	must(t, a.Close(), a.Set("other", []byte("2")), a.Delete("gone"))
	before := a.app.all()
	a = share(t, a.n, a.app, Options{})
	sourcetest.Exchange(t, a.n, b.n)
	want(t, a, before)
	want(t, b, map[string]string{"same": "1", "other": "2"})
}

// TestErrors: a store that cannot be read has deleted nothing.
func TestErrors(t *testing.T) {
	for _, err := range []error{errors.New("locked"), fmt.Errorf("no keychain: %w", yggsync.ErrAway)} {
		a, b := two(t, Options{})
		a.put(t, "k", "one")
		sourcetest.Exchange(t, a.n, b.n)
		b.fail(err)
		if got := b.Scan(t.Context()); !errors.Is(got, err) {
			t.Fatal(got)
		}
		if got := b.n.Changed(t.Context(), "test", "k"); !errors.Is(got, err) || len(b.n.Items("test")) != 1 {
			t.Fatal("a key that cannot be read is taken for one deleted: ", got)
		}
		b.Changed("k")
		if got := b.Close(); !errors.Is(got, err) {
			t.Fatal("what was told of is not taken, and Close is silent: ", got)
		}
		if _, got := Share(b.n, "test", b.app, Options{}); !errors.Is(got, err) {
			t.Fatal("whether it is lost, nobody knows: ", got)
		}
		b.fail(nil)
		b = share(t, b.n, b.app, Options{})
		a.put(t, "l", "two")
		sourcetest.Exchange(t, a.n, b.n)
		want(t, a, map[string]string{"k": "one", "l": "two"})
		want(t, b, map[string]string{"k": "one", "l": "two"})
	}
}

func TestAnew(t *testing.T) {
	a, b := two(t, Options{})
	a.put(t, "k", "one")
	sourcetest.Exchange(t, a.n, b.n)
	must(t, b.Close())
	b = share(t, b.n, newApp(), Options{Anew: true})
	sourcetest.Exchange(t, a.n, b.n)
	want(t, a, map[string]string{"k": "one"})
	want(t, b, map[string]string{"k": "one"})
}

// TestLock: a change of the app's between the look and the write is not lost.
func TestLock(t *testing.T) {
	var lock sync.Mutex
	a := newApp()
	src := newSource(a, &lock)
	it, err := src.Put(yggsync.Item{Key: "k", Size: 3}, strings.NewReader("one"), "")
	must(t, err)
	done := make(chan struct{})
	a.between = func() {
		go func() {
			lock.Lock()
			_ = a.Set("k", []byte("the app's"))
			lock.Unlock()
			close(done)
		}()
		time.Sleep(20 * time.Millisecond)
	}
	_, err = src.Put(yggsync.Item{Key: "k", Size: 3}, strings.NewReader("two"), it.Stamp)
	must(t, err)
	<-done
	if a.all()["k"] != "the app's" {
		t.Fatal("written over")
	}
	if _, err := src.Put(yggsync.Item{Key: "k", Size: 3}, strings.NewReader("two"), it.Stamp); !errors.Is(err, yggsync.ErrChanged) {
		t.Fatal(err)
	}
}

func TestMerge(t *testing.T) {
	a, b := two(t, Options{Merge: func(_ string, base, x, y []byte) ([]byte, error) {
		return bytes.Join([][]byte{base, x, y}, []byte("|")), nil
	}})
	a.put(t, "k", "0")
	sourcetest.Exchange(t, a.n, b.n)
	a.put(t, "k", "1")
	time.Sleep(5 * time.Millisecond)
	b.put(t, "k", "2")
	sourcetest.Exchange(t, a.n, b.n)
	sourcetest.Exchange(t, a.n, b.n)
	want(t, a, map[string]string{"k": "0|1|2"})
	want(t, b, map[string]string{"k": "0|1|2"})
}

// TestNotOnDisk: with no Merge, no value is in any file of yggsync's.
func TestNotOnDisk(t *testing.T) {
	dir := t.TempDir()
	x, y := sourcetest.Node(t, "a"), sourcetest.NodeIn(t, "b", dir)
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	a, b := share(t, x, newApp(), Options{}), share(t, y, newApp(), Options{})
	a.put(t, "token", "secret0")
	sourcetest.Exchange(t, x, y)
	a.put(t, "token", "secret1")
	time.Sleep(5 * time.Millisecond)
	b.put(t, "token", "secret2")
	sourcetest.Exchange(t, x, y)
	want(t, a, map[string]string{"token": "secret2"})
	files := 0
	must(t, filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		files++
		data, err := os.ReadFile(p)
		if bytes.Contains(data, []byte("secret")) || bytes.Contains(data, []byte("c2VjcmV0")) {
			t.Errorf("%s has it", p)
		}
		return err
	}))
	if files < 3 {
		t.Fatal(files)
	}
}

func TestTooLong(t *testing.T) {
	a, b := two(t, Options{})
	must(t, a.Set("long", make([]byte, MaxValue+1)))
	if err := a.Scan(t.Context()); !errors.Is(err, yggsync.ErrRefused) {
		t.Fatal(err)
	}
	a.app.Delete("long")
	a.put(t, "k", strings.Repeat("v", MaxValue))
	sourcetest.Exchange(t, a.n, b.n)
	if len(b.all()["k"]) != MaxValue {
		t.Fatal("not here")
	}
}

// timed is a store that keeps the times of its values.
type timed struct {
	*app
	at map[string]time.Time
}

func (s timed) Modified(key string) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.at[key], nil
}

func (s timed) SetAt(key string, value []byte, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.vals[key], s.at[key] = string(value), at
	return nil
}

func newTimed() timed { return timed{newApp(), map[string]time.Time{}} }

// TestTimes: a change found late counts from when it was made, if the store
// knows; the time goes with the value.
func TestTimes(t *testing.T) {
	x, y := sourcetest.Node(t, "a"), sourcetest.Node(t, "b")
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	mac, phone := newTimed(), newTimed()
	ten, noon := time.UnixMilli(1_800_000_000_000), time.UnixMilli(1_800_007_200_000)
	must(t, phone.SetAt("k", []byte("phone, at noon"), noon))
	p, err := Share(y, "test", phone, Options{})
	must(t, err)
	defer p.Close()
	time.Sleep(2 * time.Millisecond)
	must(t, mac.SetAt("k", []byte("mac, at ten"), ten)) // shared after the phone
	m, err := Share(x, "test", mac, Options{})
	must(t, err)
	defer m.Close()
	sourcetest.Exchange(t, x, y)
	for _, s := range []timed{mac, phone} {
		if s.all()["k"] != "phone, at noon" || !s.at["k"].Equal(noon) {
			t.Fatal(s.all(), s.at)
		}
	}
}

func TestTimedSource(t *testing.T) {
	sourcetest.Limit(t, MaxValue, func(t *testing.T) yggsync.Source { return newSource(newTimed(), new(sync.Mutex)) })
}

type slow struct {
	*app
	flushed int
}

func (s *slow) Flush() error { s.flushed++; return s.err }

func TestFlush(t *testing.T) {
	n := sourcetest.Node(t, "a")
	s := &slow{app: newApp()}
	must(t, s.Set("k", nil))
	st, err := Share(n, "test", s, Options{})
	must(t, err)
	defer st.Close()
	if s.flushed == 0 {
		t.Fatal("the store was not waited for")
	}
}

// TestAnyOrder: whatever is done and lost, the devices come to be the same.
func TestAnyOrder(t *testing.T) {
	for seed := range 30 {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(uint64(seed), 5))
			var ss []shared
			for i := range 3 {
				ss = append(ss, share(t, sourcetest.Node(t, fmt.Sprint(i)), newApp(), Options{}))
			}
			for _, a := range ss {
				for _, b := range ss {
					if a.n != b.n {
						must(t, a.n.Add(b.n.Address()))
					}
				}
			}
			for step := range 60 {
				i, k := r.IntN(3), fmt.Sprint("k", r.IntN(5))
				switch n := r.IntN(10); {
				case n < 5:
					ss[i].put(t, k, fmt.Sprint(step))
				case n < 6:
					ss[i].del(t, k)
				case n < 7:
					must(t, ss[i].Close())
					lost := r.IntN(2) == 0
					if lost {
						ss[i].app = newApp()
					}
					ss[i] = share(t, ss[i].n, ss[i].app, Options{Anew: lost})
				default:
					if j := r.IntN(3); i != j {
						sourcetest.Exchange(t, ss[i].n, ss[j].n)
					}
				}
			}
			for range 3 {
				sourcetest.Exchange(t, ss[0].n, ss[1].n)
				sourcetest.Exchange(t, ss[1].n, ss[2].n)
			}
			want(t, ss[1], ss[0].all())
			want(t, ss[2], ss[0].all())
			for _, s := range ss {
				must(t, s.n.Verify(context.Background()))
			}
		})
	}
}

// TestAllGone: a store with nothing in it, that had something, is a lost one;
// one emptied while it was shared is empty.
func TestAllGone(t *testing.T) {
	a, b := two(t, Options{})
	a.put(t, "k", "1")
	a.put(t, "l", "1")
	sourcetest.Exchange(t, a.n, b.n)
	must(t, b.Close())
	b = share(t, b.n, newApp(), Options{})
	meet(t, a, b)
	want(t, a, map[string]string{"k": "1", "l": "1"})
	want(t, b, map[string]string{"k": "1", "l": "1"})
	must(t, b.Delete("k"), b.Delete("l"))
	b.Changed("k", "l")
	must(t, b.Close()) // told of just before the end
	b = share(t, b.n, b.app, Options{})
	meet(t, a, b)
	want(t, a, map[string]string{})
	want(t, b, map[string]string{})
}
