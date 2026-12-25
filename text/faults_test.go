package text

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/kv"
	"github.com/svanichkin/yggsync/sourcetest"
)

// flaky is a store that fails now and then.
type flaky struct {
	*app
	mu  sync.Mutex
	r   *rand.Rand
	one int
}

func (s *flaky) next() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.one == 0 || s.r.IntN(s.one) != 0 {
		return nil
	}
	return errors.New("locked")
}

func (s *flaky) set(n int) { s.mu.Lock(); s.one = n; s.mu.Unlock() }

func (s *flaky) Get(k string) ([]byte, bool, error) {
	if err := s.next(); err != nil {
		return nil, false, err
	}
	return s.app.Get(k)
}

func (s *flaky) Set(k string, v []byte) error {
	if err := s.next(); err != nil {
		return err
	}
	return s.app.Set(k, v)
}

func (s *flaky) Delete(k string) error {
	if err := s.next(); err != nil {
		return err
	}
	return s.app.Delete(k)
}

func (s *flaky) Keys() ([]string, error) {
	if err := s.next(); err != nil {
		return nil, err
	}
	return s.app.Keys()
}

func (s *flaky) Flush() error { return s.next() }

// TestFaults: whatever call of the store fails, no letter written is lost, and
// none is there twice.
func TestFaults(t *testing.T) {
	runs := uint64(30)
	if testing.Short() {
		runs = 6
	}
	for seed := range runs {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 9))
			var ns []*yggsync.Node
			var ts []*Text
			var ss []*flaky
			for i := range 2 {
				ns = append(ns, sourcetest.Node(t, fmt.Sprint(i)))
				ss = append(ss, &flaky{app: newApp(), r: rand.New(rand.NewPCG(seed, uint64(i)))})
				x, err := Share(ns[i], "test", ss[i], Options{Every: time.Millisecond})
				must(t, err)
				t.Cleanup(func() { x.Close() })
				ts = append(ts, x)
			}
			must(t, ns[0].Add(ns[1].Address()))
			must(t, ns[1].Add(ns[0].Address()))
			wrote := 0
			for range 40 {
				i := r.IntN(2)
				ss[i].set(2 + r.IntN(8))
				if d, err := ts[i].Open("d"); err == nil {
					must(t, d.Edit(r.IntN(d.Len()+1), 0, "x"))
					wrote++
					_ = d.Flush()
					d.Take()
				}
				if d, err := ts[i].Open("other"); err == nil {
					_ = d.Set("some")
					_ = d.Close()
					_ = ts[i].Delete("other")
				}
				_, _ = ts[i].Docs()
				for _, s := range ss {
					s.set(0)
				}
				if r.IntN(4) == 0 {
					trySync(ns[0], ns[1])
				}
			}
			for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				var all []string
				for i, x := range ts {
					d, err := x.Open("d")
					must(t, err)
					must(t, d.Flush())
					_ = ns[i].Scan(t.Context(), "test")
				}
				trySync(ns[0], ns[1])
				for _, x := range ts {
					d, _ := x.Open("d")
					d.Take()
					all = append(all, d.String())
				}
				if all[0] == all[1] && strings.Count(all[0], "x") == wrote {
					break
				}
				if time.Now().After(end) {
					t.Fatal(wrote, all)
				}
			}
		})
	}
}

// TestRefuses: what is not a document, or not open.
func TestRefuses(t *testing.T) {
	a := newApp()
	must(t, a.Set("not of ours", []byte("x")))
	must(t, a.Set("d/other-1", []byte("damaged")))
	n := sourcetest.Node(t, "a")
	x, err := Share(n, "test", a, Options{})
	must(t, err)
	if _, err := Share(n, "test", a, Options{}); err == nil {
		t.Fatal("shared twice")
	}
	for _, name := range []string{"", "\xff"} {
		if _, err := x.Open(name); err == nil {
			t.Fatalf("%q is opened", name)
		}
	}
	if d, err := x.Open("d"); err != nil || d.Whole() || d.String() != "" {
		t.Fatal(err)
	}
	if docs, err := x.Docs(); err != nil || len(docs) != 1 {
		t.Fatal(docs, err)
	}
	d, err := x.Open("e")
	must(t, err)
	must(t, x.Close())
	if _, err := x.Open("f"); !errors.Is(err, errClosed) {
		t.Fatal(err)
	}
	if d.Edit(0, 0, "x") == nil || d.Set("x") == nil {
		t.Fatal("written with all closed")
	}
	var _ kv.KV = a
}

// trySync is sourcetest.Exchange, that may fail: the documents are being written.
func trySync(a, b *yggsync.Node) {
	x, y := net.Pipe()
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
	defer stop()
	sa, sb := a.Connect(ctx, x, b.Address()), b.Connect(ctx, y, a.Address())
	defer sa.Close()
	defer sb.Close()
	_ = sa.Sync(ctx)
	_ = sb.Pull(ctx)
}

// TestClosedAgain: it ends nothing of the documents shared since, and writes
// what the store did not take before.
func TestClosedAgain(t *testing.T) {
	n, app := sourcetest.Node(t, "a"), newApp()
	open := func() *Text {
		t.Helper()
		x, err := Share(n, "test", app, Options{Every: time.Hour})
		must(t, err)
		return x
	}
	one := open()
	d, err := one.Open("d")
	must(t, err)
	must(t, d.Set("text"))
	bad := errors.New("no")
	fail := func(err error) {
		app.mu.Lock()
		app.err = err
		app.mu.Unlock()
	}
	fail(bad)
	if err := one.Close(); !errors.Is(err, bad) {
		t.Fatal(err)
	}
	fail(nil)
	got := make(chan error, 4)
	for range cap(got) {
		go func() { got <- one.Close() }()
	}
	for range cap(got) {
		must(t, <-got)
	}
	two := open()
	must(t, one.Close())
	must(t, n.Scan(t.Context(), "test"))
	if d, err = two.Open("d"); err != nil || d.String() != "text" {
		t.Fatal(err, d)
	}
	must(t, two.Close())
}

// buffered is a store whose values are on the disk after Flush alone.
type buffered struct {
	*app
	mu      sync.Mutex
	no      error
	flushes int
	disk    string
}

func (s *buffered) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushes++
	if s.no == nil {
		s.disk = s.all()
	}
	return s.no
}

// TestCloseSaved: Close is nil when all is on the disk, and not before.
func TestCloseSaved(t *testing.T) {
	bad := errors.New("no")
	for _, what := range []string{"Set", "Flush"} {
		t.Run(what, func(t *testing.T) {
			n := sourcetest.Node(t, "a")
			s := &buffered{app: newApp()}
			fail := func(err error) {
				if what == "Set" {
					s.app.mu.Lock()
					defer s.app.mu.Unlock()
					s.app.err = err
				} else {
					s.mu.Lock()
					defer s.mu.Unlock()
					s.no = err
				}
			}
			x, err := Share(n, "test", s, Options{Every: time.Hour})
			must(t, err)
			d, err := x.Open("d")
			must(t, err)
			must(t, d.Set("text"))
			fail(bad)
			for range 2 {
				if err := x.Close(); !errors.Is(err, bad) {
					t.Fatal(err)
				}
			}
			fail(nil)
			got := make(chan error, 3)
			for range cap(got) {
				go func() { got <- x.Close() }()
			}
			for range cap(got) {
				must(t, <-got)
			}
			if s.disk == "" || s.disk != s.all() {
				t.Fatal("said to be saved, and is not")
			}
			was := s.flushes
			must(t, x.Close())
			if s.flushes != was {
				t.Fatal("the store is used after the end")
			}
			y, err := Share(n, "test", s, Options{})
			must(t, err)
			if d, err = y.Open("d"); err != nil || d.String() != "text" {
				t.Fatal(err)
			}
			must(t, y.Close())
		})
	}
}
