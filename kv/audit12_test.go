package kv

import (
	"errors"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/sourcetest"
)

// An answer is not put over a value that came after the user was asked.
func TestResolveChanged(t *testing.T) {
	for name, answer := range map[string]Answer{"earlier": Earlier, "mine": Value([]byte("mine"))} {
		a, b := two(t, Options{Conflict: Ask})
		apart(t, a, b)
		c := waiting(t, a)[0]
		time.Sleep(3 * time.Millisecond)
		b.put(t, "k", "newer")
		meet(t, a, b)
		if err := a.Resolve(c, answer); !errors.Is(err, yggsync.ErrChanged) {
			t.Fatal(name, err)
		}
		want(t, a, map[string]string{"k": "newer", c.at: "earlier"})
		must(t, a.Resolve(waiting(t, a)[0], answer))
		meet(t, a, b)
		for _, s := range []shared{a, b} {
			want(t, s, map[string]string{"k": name})
		}
	}
	a, b := two(t, Options{Conflict: Ask}) // what is in place stays: whatever it is
	apart(t, a, b)
	c := waiting(t, a)[0]
	a.put(t, "k", "newer")
	must(t, a.Resolve(c, Later))
	want(t, a, map[string]string{"k": "newer"})
}

// The oldest first, of any time, before 1970 too.
func TestConflictsOrder(t *testing.T) {
	x, y := sourcetest.Node(t, "a"), sourcetest.Node(t, "b")
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	m, o := newTimed(), newTimed()
	for key, year := range map[string]int{"a": 2020, "b": 1999, "c": 1960} {
		at := time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
		must(t, m.SetAt(key, []byte("earlier"), at), o.SetAt(key, []byte("later"), at.AddDate(20, 0, 0)))
	}
	a, err := Share(x, "test", m, Options{Conflict: Ask})
	must(t, err)
	defer a.Close()
	b, err := Share(y, "test", o, Options{Conflict: Ask})
	must(t, err)
	defer b.Close()
	sourcetest.Exchange(t, x, y)
	sourcetest.Exchange(t, x, y)
	all, err := a.Conflicts()
	must(t, err)
	got := ""
	for _, c := range all {
		got += c.Key
	}
	if got != "cba" {
		t.Fatal(got)
	}
}

// With the answer in place and the value that waited there still, for the store failed
// between the two, the same Resolve ends it.
func TestResolveAgain(t *testing.T) {
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b)
	c := waiting(t, a)[0]
	no := errors.New("no")
	a.app.mu.Lock()
	a.onSet = func(string) { a.app.err = no }
	a.app.mu.Unlock()
	if err := a.Resolve(c, Value([]byte("mine"))); !errors.Is(err, no) {
		t.Fatal(err)
	}
	a.app.mu.Lock()
	a.app.onSet, a.app.err = nil, nil
	a.app.mu.Unlock()
	want(t, a, map[string]string{"k": "mine", c.at: "earlier"})
	must(t, a.Resolve(c, Value([]byte("mine"))))
	want(t, a, map[string]string{"k": "mine"})
}
