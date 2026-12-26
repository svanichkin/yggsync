package kv

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/solve"
	"github.com/svanichkin/yggsync/sourcetest"
)

// moody is an app's store some of whose calls fail.
type moody struct {
	*app
	keys, del atomic.Bool
	get       atomic.Pointer[string] // of this key
	calls     atomic.Int32
}

var errBusy = errors.New("busy")

func (m *moody) Keys() ([]string, error) {
	m.calls.Add(1)
	if m.keys.Load() {
		return nil, errBusy
	}
	return m.app.Keys()
}

func (m *moody) Get(key string) ([]byte, bool, error) {
	m.calls.Add(1)
	if bad := m.get.Load(); bad != nil && *bad == key {
		return nil, false, errBusy
	}
	return m.app.Get(key)
}

func (m *moody) Delete(key string) error {
	m.calls.Add(1)
	if m.del.Load() {
		return errBusy
	}
	return m.app.Delete(key)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal(what)
		}
	}
}

// The store failed as the Resolver was to be asked: it is asked later, by itself, and
// at the next Scan. For an error of its own it is not asked again.
func TestResolverAskedLater(t *testing.T) {
	first := solve.First
	t.Cleanup(func() { solve.First = first }) // when none is open
	for name, c := range map[string]struct {
		wait time.Duration
		scan bool
		bad  func(m *moody) *atomic.Bool
	}{
		"keys, by itself": {10 * time.Millisecond, false, func(m *moody) *atomic.Bool { return &m.keys }},
		"keys, a Scan":    {time.Hour, true, func(m *moody) *atomic.Bool { return &m.keys }},
		"delete":          {10 * time.Millisecond, false, func(m *moody) *atomic.Bool { return &m.del }},
	} {
		t.Run(name, func(t *testing.T) {
			solve.First = c.wait
			a, b := two(t, Options{Conflict: Ask})
			a.put(t, "k", "earlier")
			time.Sleep(3 * time.Millisecond)
			b.put(t, "k", "later")
			must(t, a.Close())
			m := &moody{app: a.app}
			s, err := Share(a.n, "test", m, Options{Resolver: func(context.Context, string, []byte, []byte) ([]byte, error) { return []byte("both"), nil }})
			must(t, err)
			defer s.Close()
			c.bad(m).Store(true)
			meet(t, a, b)
			time.Sleep(30 * time.Millisecond)
			if n := len(a.all()); n != 2 {
				t.Fatal("nothing waits: ", a.all())
			}
			c.bad(m).Store(false)
			if c.scan {
				must(t, s.Scan(t.Context()))
			}
			eventually(t, "it was not asked", func() bool { return maps.Equal(a.all(), map[string]string{"k": "both"}) })
			eventually(t, "it was not sent", func() bool {
				meet(t, a, b)
				return maps.Equal(b.all(), map[string]string{"k": "both"})
			})
		})
	}
	solve.First = time.Millisecond
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b)
	must(t, a.Close())
	var asked atomic.Int32
	share(t, a.n, a.app, Options{Resolver: func(context.Context, string, []byte, []byte) ([]byte, error) {
		asked.Add(1)
		return nil, errBusy
	}})
	eventually(t, "it was not asked", func() bool { return asked.Load() > 0 })
	time.Sleep(50 * time.Millisecond)
	if n := asked.Load(); n != 1 {
		t.Fatal("asked again after an error of its own: ", n)
	}
}

// Two that waited of one second are both kept; the same one is not kept twice.
func TestBothOfOneSecond(t *testing.T) {
	a, b := two(t, Options{Conflict: Ask})
	at := time.Date(2026, 12, 25, 14, 30, 5, 0, time.UTC).UnixMilli()
	wait := func(ms int64, v string) {
		must(t, a.Set(a.copyAt(at+ms), []byte(v)))
	}
	must(t, a.Set("k", []byte("now")))
	wait(100, "one")
	wait(200, "two")
	wait(300, "one")
	wait(400, "three")
	must(t, a.Scan(t.Context()))
	for _, c := range waiting(t, a) {
		must(t, a.Resolve(c, Both))
	}
	all := map[string]string{"k": "now", "k (conflict 2026-12-25 14-30-05)": "one", "k (conflict 2026-12-25 14-30-05 2)": "two", "k (conflict 2026-12-25 14-30-05 3)": "three"}
	want(t, a, all)
	meet(t, a, b)
	want(t, b, all)
}

func (s shared) copyAt(ms int64) string {
	return s.opts.copy(yggsync.Item{Key: "k", Modified: ms}, yggsync.Item{Key: "k", Modified: ms + 5000})
}

// What an answer did goes to the others, though the value that waited could not be
// taken away; and the answer may be given again.
func TestResolvedInPart(t *testing.T) {
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b)
	must(t, a.Close())
	m := &moody{app: a.app}
	s, err := Share(a.n, "test", m, Options{Conflict: Ask})
	must(t, err)
	defer s.Close()
	x := shared{a.app, s, a.n}
	m.del.Store(true)
	c := waiting(t, x)[0]
	if err := s.Resolve(c, Earlier); !errors.Is(err, errBusy) {
		t.Fatal(err)
	}
	meet(t, x, b)
	if b.all()["k"] != "earlier" || len(waiting(t, b)) != 1 {
		t.Fatal(b.all())
	}
	m.del.Store(false)
	must(t, s.Resolve(c, Later))
	meet(t, x, b)
	want(t, b, map[string]string{"k": "earlier"})
	if err := s.Resolve(c, Later); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
}

// One value that cannot be read hides none of the others.
func TestConflictsInPart(t *testing.T) {
	a, b := two(t, Options{Conflict: Ask})
	for _, k := range []string{"k", "l"} {
		a.put(t, k, "earlier")
		time.Sleep(3 * time.Millisecond)
		b.put(t, k, "later")
	}
	meet(t, a, b)
	must(t, a.Close())
	m := &moody{app: a.app}
	s, err := Share(a.n, "test", m, Options{Conflict: Ask})
	must(t, err)
	defer s.Close()
	all, err := s.Conflicts()
	must(t, err)
	if len(all) != 2 {
		t.Fatal(all)
	}
	m.get.Store(&all[0].at)
	left, err := s.Conflicts()
	if !errors.Is(err, errBusy) || len(left) != 1 || left[0].Key != all[1].Key {
		t.Fatal(left, err)
	}
}

// After Close the app's store is asked nothing, and Close waits for what is asked.
func TestClosedStoreNotAsked(t *testing.T) {
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b)
	must(t, a.Close())
	m := &moody{app: a.app}
	s, err := Share(a.n, "test", m, Options{Conflict: Ask})
	must(t, err)
	c := waiting(t, shared{a.app, s, a.n})[0]
	done, err := s.enter()
	must(t, err)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case <-closed:
		t.Fatal("Close did not wait")
	case <-time.After(30 * time.Millisecond):
	}
	done()
	must(t, <-closed)
	again := share(t, a.n, a.app, Options{Conflict: Ask}) // another's by now
	was, had := m.calls.Load(), maps.Clone(a.all())
	if _, err := s.Conflicts(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err := s.Resolve(c, Earlier); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if m.calls.Load() != was || !maps.Equal(a.all(), had) {
		t.Fatal("the store was used")
	}
	sourcetest.Exchange(t, a.n, b.n)
	must(t, again.Resolve(c, Later))
}

// Closed, the node has nothing more written in its folder, whatever is told of just then.
func TestNothingNotedAfterClose(t *testing.T) {
	n, err := yggsync.Open(yggsync.Config{Dir: t.TempDir(), Address: "200::1"})
	must(t, err)
	a := share(t, n, newApp(), Options{})
	a.fail(yggsync.ErrAway)
	names := map[string]bool{"k": true}
	in, on, closed := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() { _ = n.Within(func() error { close(in); <-on; return nil }) }()
	<-in
	go func() { closed <- n.Close() }()
	select {
	case <-closed:
		t.Fatal("Close did not wait")
	case <-time.After(30 * time.Millisecond):
	}
	close(on)
	must(t, <-closed)
	s := &Store{node: n, name: "other", src: a.src, opts: a.opts}
	if err := s.note(names); !errors.Is(err, yggsync.ErrClosed) || s.noted != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(toldFile(n, "other")); err == nil {
		t.Fatal("it was written")
	}
}
