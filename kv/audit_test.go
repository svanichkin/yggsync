package kv

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/sourcetest"
)

// asked is an app's store whose Keys does something before.
type asked struct {
	*app
	keys func() error
}

func (a *asked) Keys() ([]string, error) {
	if err := a.keys(); err != nil {
		return nil, err
	}
	return a.app.Keys()
}

// A store that had something and cannot say what it has is not shared: it may
// be empty by now, and an empty one deletes all.
func TestLostUnknown(t *testing.T) {
	for _, no := range []error{errors.New("locked"), fmt.Errorf("no keychain: %w", yggsync.ErrAway)} {
		for _, empty := range []bool{false, true} {
			t.Run(fmt.Sprint(no, " empty ", empty), func(t *testing.T) {
				a, b := two(t, Options{})
				a.put(t, "k", "one")
				sourcetest.Exchange(t, a.n, b.n)
				must(t, a.Close())
				store := a.app
				if empty {
					store = newApp()
				}
				times := 0
				bad := &asked{store, func() error {
					if times++; times < 3 {
						return no
					}
					return nil
				}}
				for range 2 {
					if _, err := Share(a.n, "test", bad, Options{}); !errors.Is(err, no) {
						t.Fatal(err)
					}
					if a.n.Scan(t.Context(), "test") == nil {
						t.Fatal("shared all the same")
					}
				}
				s, err := Share(a.n, "test", bad, Options{})
				must(t, err)
				defer s.Close()
				sourcetest.Exchange(t, a.n, b.n)
				want(t, b, map[string]string{"k": "one"})
				want(t, shared{app: store}, map[string]string{"k": "one"})
			})
		}
	}
	// One that had nothing has nothing to lose: it is looked at again.
	n, store := sourcetest.Node(t, "new"), newApp()
	store.fail(yggsync.ErrAway)
	s := share(t, n, store, Options{})
	if !n.Waiting("test") {
		t.Fatal("it is not there")
	}
	store.fail(nil)
	must(t, s.Set("k", []byte("one")), s.Scan(t.Context()))
	if len(n.Items("test")) != 1 {
		t.Fatal(n.Items("test"))
	}
}

// A device in touch while Share looks whether the store is lost is told
// nothing, and puts nothing in it.
func TestLostInTouch(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprint("empty ", empty), func(t *testing.T) {
			a, b := two(t, Options{})
			for _, k := range []string{"k", "l"} {
				a.put(t, k, "one")
			}
			sourcetest.Exchange(t, a.n, b.n)
			must(t, a.Close())
			b.put(t, "k", "two") // what A has of it is to be looked at
			store := a.app
			if empty {
				store = newApp()
			}
			x, y := net.Pipe()
			ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
			defer stop()
			sa, sb := a.n.Connect(ctx, x, b.n.Address()), b.n.Connect(ctx, y, a.n.Address())
			defer sa.Close()
			defer sb.Close()
			first := true
			s, err := Share(a.n, "test", &asked{store, func() error {
				if first {
					first = false
					must(t, sa.Pull(ctx), sb.Pull(ctx)) // it is as one that is away
					if got := len(a.n.Items("test")); got != 2 {
						t.Error("taken for deleted: ", got)
					}
					if got := store.all(); empty && len(got) != 0 || !empty && got["k"] != "one" {
						t.Error("put before it is known what is there: ", got)
					}
				}
				return nil
			}}, Options{})
			must(t, err)
			defer s.Close()
			must(t, sa.Pull(ctx), sb.Pull(ctx))
			for _, one := range []shared{b, {app: store}} {
				want(t, one, map[string]string{"k": "two", "l": "one"})
			}
		})
	}
}

// Closed again, by many or after the node, it ends nothing of another's.
func TestClosedAgain(t *testing.T) {
	n := sourcetest.Node(t, "a")
	open := func() *Store {
		t.Helper()
		s, err := Share(n, "test", newApp(), Options{})
		must(t, err)
		return s
	}
	one := open()
	got := make(chan error, 4)
	for range cap(got) {
		go func() { got <- one.Close() }()
	}
	for range cap(got) {
		must(t, <-got)
	}
	two := open()
	must(t, one.Close(), two.Scan(t.Context()))
	must(t, n.Unshare("test")) // the app's own way
	three := open()
	must(t, two.Close(), one.Close(), three.Scan(t.Context()))
	must(t, n.Close(), three.Close(), three.Close())
}

// What was told of and could not be looked at is not forgotten: Close says so,
// and the store with nothing in it is not taken for a lost one.
func TestToldLater(t *testing.T) {
	no := fmt.Errorf("no keychain: %w", yggsync.ErrAway)
	begin := func(t *testing.T, keys ...string) (a, b shared) {
		a, b = two(t, Options{})
		for _, k := range keys {
			a.put(t, k, "old")
		}
		sourcetest.Exchange(t, a.n, b.n)
		for _, k := range keys {
			must(t, a.Delete(k))
		}
		a.fail(no)
		return a, b
	}
	none := map[string]string{}
	files := func(n *yggsync.Node) int {
		all, _ := filepath.Glob(filepath.Join(n.Dir(), "kv", "*.json")) // not one being written
		return len(all)
	}
	t.Run("closed meanwhile", func(t *testing.T) {
		a, b := begin(t, "k", "l")
		a.Changed("k", "l")
		for range 2 {
			if err := a.Close(); !errors.Is(err, no) {
				t.Fatal(err)
			}
		}
		if _, err := Share(a.n, "test", a.app, Options{}); !errors.Is(err, no) || files(a.n) != 1 {
			t.Fatal(err, files(a.n))
		}
		a.fail(nil)
		a = share(t, a.n, a.app, Options{})
		sourcetest.Exchange(t, a.n, b.n)
		want(t, a, none)
		want(t, b, none)
		must(t, a.Close())
		if files(a.n) != 0 {
			t.Fatal("the note is there still")
		}
		// It is not for the next time: now it is lost.
		a = share(t, a.n, a.app, Options{})
		b.put(t, "k", "new")
		sourcetest.Exchange(t, a.n, b.n)
		must(t, a.Close(), a.Delete("k"))
		a = share(t, a.n, a.app, Options{})
		sourcetest.Exchange(t, a.n, b.n)
		want(t, a, map[string]string{"k": "new"})
	})
	t.Run("killed meanwhile", func(t *testing.T) {
		a, b := begin(t, "k")
		a.Changed("k")
		for end := time.Now().Add(5 * time.Second); files(a.n) == 0; time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal("not noted while it is shared")
			}
		}
		must(t, a.n.Unshare("test")) // no Close
		a.fail(nil)
		a = share(t, a.n, a.app, Options{})
		sourcetest.Exchange(t, a.n, b.n)
		want(t, b, none)
	})
	t.Run("only some told of", func(t *testing.T) {
		a, b := begin(t, "k", "l")
		a.Changed("k")
		if a.Close() == nil {
			t.Fatal("silent")
		}
		a.fail(nil)
		a = share(t, a.n, a.app, Options{})
		sourcetest.Exchange(t, a.n, b.n)
		want(t, a, map[string]string{"k": "old", "l": "old"}) // who knows
		want(t, b, map[string]string{"k": "old", "l": "old"})
	})
	t.Run("back while it is shared", func(t *testing.T) {
		a, b := two(t, Options{})
		a.put(t, "k", "old")
		sourcetest.Exchange(t, a.n, b.n)
		must(t, a.Delete("k"))
		a.fail(no)
		a.Changed("k")
		time.Sleep(50 * time.Millisecond)
		a.fail(nil)
		for end := time.Now().Add(5 * time.Second); len(a.n.Items("test")) != 0; time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal("not tried again")
			}
		}
		must(t, a.Close())
	})
	t.Run("the node closed before", func(t *testing.T) {
		a, _ := begin(t, "k")
		a.Changed("k")
		for end := time.Now().Add(5 * time.Second); files(a.n) == 0 && time.Now().Before(end); {
			time.Sleep(time.Millisecond)
		}
		must(t, a.n.Close(), os.RemoveAll(filepath.Join(a.n.Dir(), "kv")))
		a.Changed("l")
		if err := a.Close(); !errors.Is(err, yggsync.ErrClosed) || files(a.n) != 0 {
			t.Fatal(err, files(a.n))
		}
	})
	t.Run("given up", func(t *testing.T) {
		a, _ := begin(t, "k")
		a.Changed("k")
		if a.Close() == nil || files(a.n) != 1 {
			t.Fatal("not noted")
		}
		must(t, a.n.Forget("test"))
		if files(a.n) != 0 {
			t.Fatal("the note is there still")
		}
	})
	t.Run("the note cannot be written", func(t *testing.T) {
		a, _ := begin(t, "k")
		must(t, os.WriteFile(filepath.Join(a.n.Dir(), "kv"), nil, 0o600))
		a.Changed("k")
		if err := a.Close(); !errors.Is(err, no) {
			t.Fatal(err)
		}
		a.fail(nil)
		if _, err := Share(a.n, "test", a.app, Options{}); err == nil {
			t.Fatal("whether something is noted is not known")
		}
	})
}

// flushed is an app's store whose Flush alone fails.
type flushed struct {
	*app
	no error
}

func (s *flushed) Flush() error { return s.no }

// One that can never be taken is told of, and holds up no Close; one that a
// store cannot put on the disk does.
func TestToldRefused(t *testing.T) {
	n := sourcetest.Node(t, "a")
	s := share(t, n, newApp(), Options{Form: upper()})
	must(t, s.Set("long", make([]byte, MaxValue+1)))
	s.Changed("long", "no such", "\x00")
	must(t, s.Close())

	bad := &flushed{app: newApp()}
	x, err := Share(n, "other", bad, Options{})
	must(t, err)
	must(t, bad.Set("k", []byte("1")))
	bad.no = errors.New("no disk")
	x.Changed("k")
	if err := x.Close(); !errors.Is(err, bad.no) {
		t.Fatal(err)
	}
}

// Seen by the core, and not on the disk: the last key deleted is deleted still
// after the next Share.
func TestToldNotFlushed(t *testing.T) {
	a, b := two(t, Options{})
	a.put(t, "k", "1")
	sourcetest.Exchange(t, a.n, b.n)
	must(t, a.Close())
	s := &flushed{app: a.app}
	x, err := Share(a.n, "test", s, Options{})
	must(t, err)
	x.stop() // what is told of now comes with Close
	<-x.stopped
	must(t, a.Delete("k"))
	s.no = errors.New("no disk")
	x.Changed("k")
	if err := x.Close(); !errors.Is(err, s.no) {
		t.Fatal(err)
	}
	a = share(t, a.n, a.app, Options{})
	sourcetest.Exchange(t, a.n, b.n)
	want(t, a, map[string]string{})
	want(t, b, map[string]string{})
}
