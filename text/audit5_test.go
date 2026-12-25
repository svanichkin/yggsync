package text

import (
	"testing"

	"github.com/svanichkin/yggsync/kv"
	"github.com/svanichkin/yggsync/sourcetest"
)

func insertion(s string) op {
	return op{kind: opInsert, size: len(s), text: []rune(s)}
}

// contradicts are values of one writer that says of one number two things.
func contradicts() (one, two []byte) {
	q := newSequence()
	w := q.writer("w")
	x, y := &section{w: w}, &section{w: w}
	x.add(insertion("hello"))
	x.add(op{kind: opDelete, size: 1, kills: []ids{{id{w, 0}, 1}}})
	y.add(insertion("hello all"))
	return encode([]*section{x}), encode([]*section{y})
}

// A device that turned bad cannot have the program fall.
func TestContradictions(t *testing.T) {
	a := open(t, "a", t.TempDir(), newApp(), Options{})
	bad := sourcetest.Node(t, "b")
	must(t, a.n.Add(bad.Address()))
	must(t, bad.Add(a.n.Address()))
	store := newApp()
	s, err := kv.Share(bad, "notes", store, kv.Options{})
	must(t, err)
	defer s.Close()
	d := a.doc(t, "list")
	must(t, d.Edit(0, 0, "milk"))
	one, two := contradicts()
	send := func(key string, value []byte) {
		must(t, store.Set(key, value))
		must(t, s.Scan(t.Context()))
		sourcetest.Exchange(t, a.n, bad)
	}
	send("list/b-0", one)
	d.Take()
	send("list/b-0", two)
	d.Take()
	must(t, d.Edit(0, 0, "bread, "))
	if d.Whole() {
		t.Error("whole, with a part that cannot be")
	}
	// Under a key of this device's own, that it goes through at each Open.
	q := newSequence()
	w, v := q.writer("w"), q.writer("v")
	x := &section{w: w, ops: []op{{kind: opDelete, size: 9, kills: []ids{{id{v, 0}, 1}}}}}
	y := &section{w: w, ops: []op{insertion("hello")}}
	z := &section{w: v, ops: []op{insertion("z")}}
	send("other/"+a.self+"-0", encode([]*section{x, y, z}))
	a.doc(t, "other")
}

func FuzzValues(f *testing.F) {
	one, two := contradicts()
	f.Add(one, two)
	f.Add(two, one)
	f.Fuzz(func(t *testing.T, a, b []byte) {
		d := &Doc{seq: newSequence(), waiting: map[*writer]*section{}}
		for _, x := range [][]byte{a, b} {
			all, err := decode(x, d.seq)
			if err != nil {
				continue
			}
			d.take(all)
			for _, s := range all {
				if _, err := decode(encode([]*section{s.forget()}), newSequence()); err != nil {
					t.Fatal(err)
				}
			}
		}
		if n := len([]rune(d.seq.String())); n != d.seq.size {
			t.Fatal(n, d.seq.size)
		}
		if j, err := join(a, b); err == nil {
			if _, err := join(j, b); err != nil {
				t.Fatal(err)
			}
		}
	})
}
