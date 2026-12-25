package text

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

func alone() *Doc {
	return &Doc{t: &Text{wake: make(chan struct{}, 1), self: "x"}, name: "d", seq: newSequence(), waiting: map[*writer]*section{}}
}

func (d *Doc) value() []byte {
	var all []*section
	for _, p := range d.parts {
		all = append(all, p.s.forget())
	}
	return encode(all)
}

// TestOneText: short texts written by four in the same few places, with what
// each wrote coming to the others in any order, some of it old, some of it
// before what it stands on. The text is one in the end, also for one who comes
// to all of it at once, and at each step the edits told make it.
func TestOneText(t *testing.T) {
	runs := 6000
	if testing.Short() {
		runs = 1500
	}
	for seed := range runs {
		rnd := rand.New(rand.NewPCG(uint64(seed), 2))
		ds := []*Doc{alone(), alone(), alone(), alone()}
		values := [][]byte{}
		fail := func(why string, a, b any) { t.Fatalf("seed %d: %s: %q, %q", seed, why, a, b) }
		for range 40 {
			d := ds[rnd.IntN(len(ds))]
			switch rnd.IntN(5) {
			case 0, 1:
				d.edit(rnd.IntN(min(d.seq.size, 4)+1), 0, []rune(strings.Repeat(string(rune('a'+rnd.IntN(26))), 1+rnd.IntN(3))))
			case 2:
				pos := rnd.IntN(d.seq.size + 1)
				d.edit(pos, min(d.seq.size-pos, 1+rnd.IntN(3)), nil)
			case 3:
				values = append(values, d.value())
			case 4:
				if len(values) > 0 {
					d.news = append(d.news, values[rnd.IntN(len(values))])
					was := d.seq.String()
					if got := apply(was, d.settle()); got != d.seq.String() {
						fail("the edits told", got, d.seq.String())
					}
				}
			}
			if d.seq.size != len([]rune(d.seq.String())) {
				fail("its size", d.seq.size, d.seq.String())
			}
		}
		fresh := alone()
		ds = append(ds, fresh)
		for _, d := range ds {
			values = append(values, d.value())
		}
		last := values[len(values)-len(ds):]
		for _, d := range ds {
			d.news = slices.Clone(last)
			rnd.Shuffle(len(d.news), func(i, j int) { d.news[i], d.news[j] = d.news[j], d.news[i] })
			d.settle()
		}
		for _, d := range ds {
			if d.seq.String() != ds[0].seq.String() || !d.Whole() {
				fail("not one text", d.seq, ds[0].seq)
			}
		}
		a, err1 := join(values[0], last[1])
		b, err2 := join(last[1], values[0])
		if err1 != nil || err2 != nil || !bytes.Equal(a, b) {
			fail("joined in another order", a, b)
		}
	}
}

// Typing and deleting take little room.
func TestSmall(t *testing.T) {
	d := alone()
	for i := range 1000 {
		d.edit(i, 0, []rune("a"))
	}
	if n := len(d.value()); n > 1100 || d.seq.first.after != nil {
		t.Fatal(n)
	}
	for i := range 999 {
		d.edit(999-i, 1, nil)
	}
	if n := len(d.value()); n > 80 {
		t.Fatal(n)
	}
}

func TestCompare(t *testing.T) {
	for _, c := range [][2]string{{"", ""}, {"a", ""}, {"", "a\nb"}, {"a\nb\nc\n", "a\nX\nc\nd"}, {"да\nнет\n", "да!\nне\nт"}, {"aaa", "aa"}, {"x\ny\n", "y\nx\n"}} {
		if got := apply(c[0], compare(c[0], c[1])); got != c[1] {
			t.Errorf("%q to %q: %q", c[0], c[1], got)
		}
	}
	if e := compare("one\ntwo\nthree\n", "one!\ntwo\nThree\n"); fmt.Sprint(e) != "[{3 0 !} {9 1 T}]" {
		t.Error(e)
	}
}
