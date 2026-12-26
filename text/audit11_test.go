package text

import (
	"errors"
	"testing"

	"github.com/svanichkin/yggsync"
)

// The store went away, whoever saw it first, and is back empty after Close: Close called
// again puts nothing there, and the other device keeps all.
func TestBackEmptyCloseAgain(t *testing.T) {
	for _, seen := range []string{"by a Scan", "by Close", "after it"} {
		t.Run(seen, func(t *testing.T) {
			ds := devices(t, "a", "b")
			a, b := ds[0], ds[1]
			x, y, other := a.doc(t, "n"), b.doc(t, "n"), b.doc(t, "other")
			must(t, y.Edit(0, 0, "one"))
			must(t, other.Edit(0, 0, "of b's"))
			meet(t, a, b)
			must(t, x.Edit(3, 0, " two"))
			if seen == "after it" { // closed with an error of another kind
				a.app.set(nil, errors.New("busy"))
				if a.Close() == nil {
					t.Fatal("closed")
				}
			}
			a.app.set(nil, yggsync.ErrAway)
			if seen == "by a Scan" {
				_ = a.kv.Scan(t.Context())
			}
			if err := a.Close(); !errors.Is(err, yggsync.ErrAway) {
				t.Fatal(err)
			}
			a.app.set(map[string][]byte{}, nil)
			if err := a.Close(); !errors.Is(err, yggsync.ErrLost) || len(a.app.vals) != 0 {
				t.Fatal(err, len(a.app.vals))
			}
			next, err := Share(a.n, "notes", a.app, Options{})
			must(t, err)
			was := a.Text
			a.Text = next
			meet(t, a, b)
			must(t, was.Close()) // all is back: what was typed goes there
			must(t, a.kv.Scan(t.Context()))
			b = b.again(t)
			meet(t, a, b)
			if got := b.doc(t, "other").String(); got != "of b's" {
				t.Fatalf("lost: %q", got)
			}
			if got := b.doc(t, "n").String(); got != "one two" {
				t.Fatalf("%q", got)
			}
		})
	}
}
