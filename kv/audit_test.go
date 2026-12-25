package kv

import (
	"context"
	"errors"
	"fmt"
	"net"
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
