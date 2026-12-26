package text

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/sourcetest"
)

// A value damaged in one device's store does not take the place of the whole one on
// another: that one comes back.
func TestDamageDoesNotSpread(t *testing.T) {
	for what, bad := range map[string][]byte{"other bytes": []byte("damaged on the disk"), "none": {}, "cut": nil} {
		for _, opened := range []bool{false, true} {
			t.Run(fmt.Sprint(what, opened), func(t *testing.T) {
				all := devices(t, "a", "b", "c")
				a, b, c := all[0], all[1], all[2]
				must(t, a.doc(t, "n").Edit(0, 0, "hello"))
				meet(t, a, b)
				meet(t, b, c)
				must(t, a.doc(t, "n").Close())
				keys, _ := a.app.Keys()
				if len(keys) != 1 {
					t.Fatal(keys)
				}
				if bad == nil {
					v := a.app.vals[keys[0]]
					bad = v[:len(v)/2]
				}
				if opened {
					b.doc(t, "n")
				}
				must(t, a.app.Set(keys[0], bad))
				must(t, a.kv.Scan(context.Background()))
				for range 2 {
					meet(t, a, b)
					meet(t, b, c)
					meet(t, a, c)
				}
				for _, d := range all {
					x := d.doc(t, "n")
					x.Take()
					if x.String() != "hello" || !x.Whole() {
						t.Fatalf("%s: %q, whole: %v", d.name, x.String(), x.Whole())
					}
				}
				must(t, a.doc(t, "n").Edit(5, 0, "!"))
				meet(t, a, b)
				x := b.doc(t, "n")
				x.Take()
				if x.String() != "hello!" {
					t.Fatal(x.String())
				}
			})
		}
	}
}

// slow is an app's store whose Set waits, when held.
type slow struct {
	*app
	held chan struct{}
	in   chan struct{}
	on   atomic.Bool
	bad  atomic.Bool
}

func (s *slow) Set(k string, v []byte) error {
	if s.on.Load() {
		s.in <- struct{}{}
		<-s.held
	}
	if s.bad.Load() {
		return errors.New("full")
	}
	return s.app.Set(k, v)
}

// Opened as it is being closed, a document is one to work with: a new one, or if it
// could not be closed the same.
func TestOpenAsItCloses(t *testing.T) {
	for _, fails := range []bool{false, true} {
		for range 200 {
			s := &slow{app: newApp(), held: make(chan struct{}), in: make(chan struct{})}
			x, err := Share(sourcetest.Node(t, "a"), "notes", s, Options{Every: time.Hour})
			must(t, err)
			d, err := x.Open("n")
			must(t, err)
			must(t, d.Edit(0, 0, "a"))
			s.on.Store(true)
			s.bad.Store(fails)
			closed, opened := make(chan error, 1), make(chan *Doc, 1)
			go func() { closed <- d.Close() }()
			<-s.in
			s.on.Store(false)
			go func() {
				e, err := x.Open("n")
				if err != nil {
					t.Error(err)
				}
				opened <- e
			}()
			close(s.held)
			if err := <-closed; (err != nil) != fails {
				t.Fatal(err)
			}
			e := <-opened
			if fails != (e == d) {
				t.Fatal("the same one: ", e == d)
			}
			must(t, e.Edit(1, 0, "b"))
			if e.String() != "ab" {
				t.Fatal(e.String())
			}
			s.bad.Store(false)
			must(t, x.Close())
		}
	}
}

// Delete keeps no document open that the app has not, and lets none go that it has.
func TestDeletedNotOpen(t *testing.T) {
	a := devices(t, "a")[0]
	d := a.doc(t, "mine")
	for i := range 3 {
		must(t, d.Edit(0, 0, "x"))
		must(t, a.Delete("mine"))
		must(t, a.doc(t, "other").Edit(0, 0, fmt.Sprint(i)))
		must(t, a.doc(t, "other").Close())
		must(t, a.Delete("other"))
	}
	if len(a.docs) != 1 || a.docs["mine"] != d {
		t.Fatal(a.docs)
	}
	must(t, d.Edit(0, 0, "y"))
	if all, err := a.Docs(); err != nil || len(all) != 0 {
		t.Fatal(all, err) // not written yet
	}
	must(t, d.Flush())
	if all, err := a.Docs(); err != nil || len(all) != 1 {
		t.Fatal(all, err)
	}
	a.app.mu.Lock()
	a.app.err = errors.New("full")
	a.app.mu.Unlock()
	if a.Delete("mine") == nil {
		t.Fatal("no error")
	}
	a.app.mu.Lock()
	a.app.err = nil
	a.app.mu.Unlock()
	must(t, a.Close())
	b := open(t, "b", t.TempDir(), a.app, Options{})
	if got := b.doc(t, "mine").String(); got != "" {
		t.Fatal("what was not written at first was lost: ", got)
	}
}

// After Close the store is not used, and Close waits for what is done with it.
func TestClosedStoreNotUsed(t *testing.T) {
	a := devices(t, "a")[0]
	must(t, a.doc(t, "n").Edit(0, 0, "x"))
	done, err := a.enter()
	must(t, err)
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	select {
	case <-closed:
		t.Fatal("Close did not wait")
	case <-time.After(30 * time.Millisecond):
	}
	done()
	must(t, <-closed)
	a.app.mu.Lock()
	a.app.err = errors.New("it was used")
	a.app.mu.Unlock()
	_, err1 := a.Docs()
	_, err2 := a.Open("n")
	for _, err := range []error{err1, err2, a.Delete("n")} {
		if !errors.Is(err, errClosed) {
			t.Fatal(err)
		}
	}
}
