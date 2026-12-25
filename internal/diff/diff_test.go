package diff

import (
	"bytes"
	"fmt"
	"testing"
)

// Two texts where each line found leaves one more to be found, and all is looked
// through each time.
func TestMadeToTakeForEver(t *testing.T) {
	var a, b [][]byte
	add := func(k int) {
		l := fmt.Appendf(nil, "%x\n", k)
		a, b = append(a, l, []byte("\n")), append(b, l, []byte("-\n"))
	}
	for i := 2; i < 5000; i++ {
		add(i)
		add(i - 1)
	}
	out := Lines(a, b)
	last, found := -1, 0
	for i, j := range out {
		if j < 0 {
			continue
		}
		if j <= last || !bytes.Equal(a[i], b[j]) {
			t.Fatal("not in order, or not the same:", i, j)
		}
		last = j
		found++
	}
	if found == 0 || found > 1000 { // of the 5000 there are: it is given up
		t.Fatal(found)
	}
}

func TestLines(t *testing.T) {
	split := func(s string) [][]byte { return bytes.SplitAfter([]byte(s), []byte(" ")) }
	if got := fmt.Sprint(Lines(split("a b c d e "), split("a x c d y e "))); got != "[0 -1 2 3 5 6]" {
		t.Fatal(got)
	}
}
