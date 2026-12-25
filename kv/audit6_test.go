package kv

import (
	"testing"

	"github.com/svanichkin/yggsync"
)

// Closed, it does not touch the app's store any more.
func TestResolveAfterClose(t *testing.T) {
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b)
	w := waiting(t, a)
	was := a.all()
	must(t, a.Close())
	if len(w) != 1 || a.Resolve(w[0], Earlier) == nil {
		t.Fatal(w)
	}
	if now := a.all(); len(now) != len(was) || now["k"] != was["k"] {
		t.Fatal(was, now)
	}
}

// Of two set in one and the same millisecond both stay, if they are to.
func TestBothOfOneMoment(t *testing.T) {
	of := func(c Conflict, more int64) string {
		o := Options{Conflict: c, Form: new(Form)}
		form := o.Form.whole()
		o.Form = &form
		return o.copy(yggsync.Item{Key: "k", Modified: 5}, yggsync.Item{Key: "k", Modified: 5 + more})
	}
	for _, more := range []int64{0, 1} {
		if of(KeepBoth, more) == "" || of(Newest, more) != "" || of(Ask, more) != "" { // Ask: two answers of Resolvers
			t.Error(more, of(KeepBoth, more), of(Newest, more), of(Ask, more))
		}
	}
}
