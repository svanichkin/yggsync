// Package diff finds what two texts have in common.
package diff

import (
	"bytes"
	"slices"
)

const deepest = 64 // times each line is looked at, about: a true text needs a few

// Lines gives for each line of a the line of b it is, or -1; in order. It
// begins with the lines there is one of on both sides (a "patience" diff). Texts
// made for it to take for ever are given up: what was not looked at is -1.
func Lines(a, b [][]byte) []int {
	out := make([]int, len(a))
	for i := range out {
		out[i] = -1
	}
	work := deepest * (len(a) + len(b) + 100)
	var in func(a0, a1, b0, b1 int)
	in = func(a0, a1, b0, b1 int) {
		for a0 < a1 && b0 < b1 && bytes.Equal(a[a0], b[b0]) {
			out[a0] = b0
			a0, b0 = a0+1, b0+1
		}
		for a0 < a1 && b0 < b1 && bytes.Equal(a[a1-1], b[b1-1]) {
			a1, b1 = a1-1, b1-1
			out[a1] = b1
		}
		if a0 == a1 || b0 == b1 {
			return
		}
		if work -= a1 - a0 + b1 - b0; work < 0 {
			return
		}
		type seen struct{ inA, inB, at int }
		lines := map[string]*seen{}
		for i := a0; i < a1; i++ {
			s := lines[string(a[i])]
			if s == nil {
				s = &seen{}
				lines[string(a[i])] = s
			}
			s.inA++
		}
		for i := b0; i < b1; i++ {
			if s := lines[string(b[i])]; s != nil {
				s.inB++
				s.at = i
			}
		}
		// The longest run of them that goes up in b.
		type pair struct{ i, j, before int }
		var all []pair
		var tops []int // of runs of each length, the one that ends lowest
		for i := a0; i < a1; i++ {
			s := lines[string(a[i])]
			if s.inA != 1 || s.inB != 1 {
				continue
			}
			n, _ := slices.BinarySearchFunc(tops, s.at, func(t, at int) int { return all[t].j - at })
			p := pair{i, s.at, -1}
			if n > 0 {
				p.before = tops[n-1]
			}
			all = append(all, p)
			if n == len(tops) {
				tops = append(tops, len(all)-1)
			} else {
				tops[n] = len(all) - 1
			}
		}
		if len(tops) == 0 {
			return
		}
		var run []pair
		for t := tops[len(tops)-1]; t >= 0; t = all[t].before {
			run = append(run, all[t])
		}
		for _, p := range slices.Backward(run) {
			out[p.i] = p.j
			in(a0, p.i, b0, p.j)
			a0, b0 = p.i+1, p.j+1
		}
		in(a0, a1, b0, b1)
	}
	in(0, len(a), 0, len(b))
	return out
}
