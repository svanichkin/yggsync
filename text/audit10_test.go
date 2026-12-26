package text

import (
	"errors"
	"testing"

	"github.com/svanichkin/yggsync"
)

func (a *app) set(vals map[string][]byte, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err = err; vals != nil {
		a.vals = vals
	}
}

// The store was away and is back with nothing in it: a document open is not written there
// as if it were all there is, and the others keep what they have.
func TestBackEmpty(t *testing.T) {
	for _, seen := range []string{"by the document", "by a Scan"} {
		t.Run(seen, func(t *testing.T) {
			ds := devices(t, "a", "b")
			a, b := ds[0], ds[1]
			x, y := a.doc(t, "n"), b.doc(t, "n")
			other := b.doc(t, "other")
			must(t, x.Edit(0, 0, "one "))
			must(t, other.Edit(0, 0, "of b's"))
			meet(t, a, b)
			must(t, x.Edit(4, 0, "two "))
			a.app.set(nil, yggsync.ErrAway)
			if seen == "by a Scan" {
				_ = a.kv.Scan(t.Context())
			} else if err := x.Flush(); !errors.Is(err, yggsync.ErrAway) {
				t.Fatal(err)
			}
			a.app.set(map[string][]byte{}, nil)
			must(t, x.Flush())
			for range 2 {
				meet(t, a, b)
			}
			if x.String() != "one two " || y.String() != "one two " || other.String() != "of b's" || a.doc(t, "other").String() != "of b's" {
				t.Fatalf("%q %q %q %q", x, y, other, a.doc(t, "other"))
			}
		})
	}
}

// It is back with nothing in it when the sharing has ended: what is not written is not put
// there, for the next Share would take it for all there is.
func TestBackEmptyAfterClose(t *testing.T) {
	ds := devices(t, "a", "b")
	a, b := ds[0], ds[1]
	x, y := a.doc(t, "n"), b.doc(t, "n")
	must(t, y.Edit(0, 0, "one"))
	meet(t, a, b)
	must(t, x.Edit(3, 0, " two"))
	a.app.set(nil, yggsync.ErrAway)
	if err := a.Close(); !errors.Is(err, yggsync.ErrAway) {
		t.Fatal(err)
	}
	a.app.set(map[string][]byte{}, nil)
	if a.Close() == nil || len(a.app.vals) != 0 {
		t.Fatal("written: ", a.app.vals)
	}
	was := a.Text
	next, err := Share(a.n, "notes", a.app, Options{})
	must(t, err)
	a.Text = next
	meet(t, a, b)
	if got := a.doc(t, "n").String(); got != "one" || y.String() != "one" {
		t.Fatalf("%q %q", got, y)
	}
	must(t, was.Close()) // by now it can be
	must(t, a.kv.Scan(t.Context()))
	must(t, a.Close())
	must(t, a.n.Close())
	a = open(t, a.name, a.core, a.app, Options{})
	meet(t, a, b)
	if got := a.doc(t, "n").String(); got != "one two" || y.String() != "one two" {
		t.Fatalf("%q %q", got, y)
	}
}
