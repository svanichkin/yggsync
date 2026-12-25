package text

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strings"
	"unicode/utf8"
)

// ids are size characters of one writer.
type ids struct {
	id
	size int
}

type opKind byte

const (
	opInsert opKind = iota + 1
	opDead          // insert, of what is deleted by now: how much of it there was
	opDelete
	opGone // the document was deleted
)

// op is something a writer did. It takes size of its numbers: a character
// inserted one each, any other thing one.
type op struct {
	kind        opKind
	n           uint32
	size        int
	left, right id
	text        []rune
	kills       []ids
}

// section is all one writer did, in order.
type section struct {
	w   *writer
	ops []op
}

func (s *section) end() uint32 {
	if len(s.ops) == 0 {
		return 0
	}
	o := &s.ops[len(s.ops)-1]
	return o.n + uint32(o.size)
}

// add puts one more thing at the end, with the last one if they go together.
func (s *section) add(o op) {
	o.n = s.end()
	if len(s.ops) > 0 {
		p := &s.ops[len(s.ops)-1]
		switch {
		case o.kind == opInsert && p.kind == opInsert && o.left == (id{s.w, o.n - 1}) && o.right == p.right:
			p.text = append(p.text, o.text...)
			p.size += o.size
			return
		case o.kind == opDead && p.kind == opDead && o.left == (id{s.w, o.n - 1}) && o.right == p.right:
			p.size += o.size
			return
		case o.kind == opDelete && p.kind == opDelete:
			for _, k := range o.kills {
				l := &p.kills[len(p.kills)-1]
				switch {
				case k.id == l.plus(l.size):
					l.size += k.size
				case k.plus(k.size) == l.id:
					l.id, l.size = k.id, l.size+k.size
				default:
					p.kills = append(p.kills, k)
				}
			}
			p.size += o.size
			return
		}
	}
	s.ops = append(s.ops, o)
}

// apply does what is not done yet of the section; whole: all of it. It stops at
// something that stands on what has not come yet.
func (q *sequence) apply(s *section) (moved, whole bool) {
	w := s.w
	for i := range s.ops {
		o := &s.ops[i]
		if o.n+uint32(o.size) <= w.next {
			continue
		}
		switch o.kind {
		case opInsert, opDead:
			if !o.left.known() || !o.right.known() {
				return moved, false
			}
			skip := int(w.next - o.n) // of one that has grown since
			if skip > 0 && !(id{w, w.next - 1}).known() {
				return moved, false // it was something else before: no writer of ours does so
			}
			t := &span{id: id{w, w.next}, size: o.size - skip, left: o.left, right: o.right, dead: o.kind == opDead}
			if skip > 0 {
				t.left = id{w, w.next - 1}
			}
			if !t.dead {
				t.text = slices.Clone(o.text[skip:])
			}
			q.insert(t)
		case opDelete:
			for _, k := range o.kills {
				if !k.wholly() {
					return moved, false
				}
			}
			for _, k := range o.kills {
				q.kill(k.id, k.size)
			}
		}
		w.next = o.n + uint32(o.size)
		moved = true
	}
	return moved, true
}

// wholly is whether all of the characters are here.
func (k ids) wholly() bool {
	if k.w == nil {
		return false
	}
	i, ok := k.index()
	if !ok {
		return false
	}
	for end := uint64(k.n) + uint64(k.size); ; i++ {
		s := k.w.spans[i]
		if uint64(s.n)+uint64(s.size) >= end {
			return true
		}
		if i+1 == len(k.w.spans) || k.w.spans[i+1].n != s.n+uint32(s.size) {
			return false
		}
	}
}

// forget is the section without the characters deleted since: only how many
// there were.
func (s *section) forget() *section {
	out := &section{w: s.w}
	for _, o := range s.ops {
		if o.kind != opInsert || o.n+uint32(o.size) > s.w.next || !(ids{id{s.w, o.n}, o.size}).wholly() {
			out.add(o)
			continue
		}
		for at := 0; at < o.size; {
			c := id{s.w, o.n + uint32(at)}
			t := c.span()
			n := min(o.size-at, t.size-int(c.n-t.n))
			p := op{kind: opDead, size: n, left: o.left, right: o.right}
			if at > 0 {
				p.left = c.plus(-1)
			}
			if !t.dead {
				p.kind, p.text = opInsert, slices.Clone(o.text[at:at+n])
			}
			out.add(p)
			at += n
		}
	}
	return out
}

// A value of the store is sections, of writers of one device, one after
// another: a version, whether the document was deleted by one of them, the
// names all of it speaks of, and the sections.
const version = 1

var errFormat = errors.New("text: not a document's value, or one of a later version")

func encode(all []*section) []byte {
	var names []string
	index := map[string]uint64{}
	ref := func(w *writer) uint64 {
		i, ok := index[w.name]
		if !ok {
			i = uint64(len(names))
			index[w.name] = i
			names = append(names, w.name)
		}
		return i
	}
	var b []byte
	num := func(n uint64) { b = binary.AppendUvarint(b, n) }
	place := func(a id) {
		if a.w == nil {
			num(0)
			return
		}
		num(ref(a.w) + 1)
		num(uint64(a.n))
	}
	gone := byte(0)
	num(uint64(len(all)))
	for _, s := range all {
		num(ref(s.w))
		num(uint64(len(s.ops)))
		for _, o := range s.ops {
			b = append(b, byte(o.kind))
			switch o.kind {
			case opInsert:
				place(o.left)
				place(o.right)
				t := string(o.text)
				num(uint64(len(t)))
				b = append(b, t...)
			case opDead:
				place(o.left)
				place(o.right)
				num(uint64(o.size))
			case opDelete:
				num(uint64(o.size))
				num(uint64(len(o.kills)))
				for _, k := range o.kills {
					place(k.id)
					num(uint64(k.size))
				}
			case opGone:
				gone = 1
			}
		}
	}
	head := binary.AppendUvarint([]byte{version, gone}, uint64(len(names)))
	for _, n := range names {
		head = append(append(head, byte(len(n))), n...)
	}
	return append(head, b...)
}

// saysGone is whether a value tells of a document's deletion.
func saysGone(b []byte) bool { return len(b) > 1 && b[0] == version && b[1] == 1 }

// decode reads a value, that may be anything: q is where its writers are.
func decode(b []byte, q *sequence) (all []*section, err error) {
	if len(b) < 2 || b[0] != version {
		return nil, errFormat
	}
	b = b[2:]
	bad := false
	num := func(most uint64) uint64 {
		n, l := binary.Uvarint(b)
		if l <= 0 || n > most {
			bad, b = true, nil
			return 0
		}
		b = b[l:]
		return n
	}
	cut := func(n uint64) []byte {
		if n > uint64(len(b)) {
			bad, b = true, nil
			return nil
		}
		out := b[:n]
		b = b[n:]
		return out
	}
	// Each thing counted takes a byte at the least: no count is over what is left.
	var names []*writer
	for range num(uint64(len(b))) {
		n := string(cut(num(math.MaxInt8)))
		if bad || n == "" {
			return nil, errFormat
		}
		names = append(names, q.writer(n))
	}
	name := func(i uint64) *writer {
		if i >= uint64(len(names)) {
			bad, b = true, nil
			return nil
		}
		return names[i]
	}
	place := func() id {
		i := num(math.MaxInt32)
		if i == 0 {
			return id{}
		}
		return id{name(i - 1), uint32(num(math.MaxInt32))}
	}
	for range num(uint64(len(b))) {
		s := &section{w: name(num(math.MaxInt32))}
		end := uint64(0)
		for range num(uint64(len(b))) {
			o := op{n: uint32(end), size: 1}
			if k := cut(1); !bad {
				o.kind = opKind(k[0])
			}
			switch o.kind {
			case opInsert:
				o.left, o.right = place(), place()
				t := cut(num(uint64(len(b))))
				if !utf8.Valid(t) {
					return nil, errFormat
				}
				o.text = []rune(string(t))
				o.size = len(o.text)
			case opDead:
				o.left, o.right = place(), place()
				o.size = int(num(math.MaxInt32))
			case opDelete:
				o.size = int(num(math.MaxInt32))
				n := num(uint64(len(b)))
				if n == 0 {
					bad = true
				}
				for range n {
					k := ids{place(), int(num(math.MaxInt32))}
					if k.w == nil || k.size == 0 {
						bad = true
					}
					o.kills = append(o.kills, k)
				}
			case opGone:
			default:
				bad = true
			}
			if end += uint64(o.size); bad || o.size == 0 || end > math.MaxInt32 {
				return nil, errFormat
			}
			s.ops = append(s.ops, o)
		}
		if bad {
			return nil, errFormat
		}
		all = append(all, s)
	}
	if bad || len(b) > 0 {
		return nil, errFormat
	}
	return all, nil
}

// join puts two values of one key together: of each writer all that either
// has of it, one being the beginning of the other. The same come out the same,
// byte for byte, on every device.
func join(a, b []byte) ([]byte, error) {
	q := newSequence()
	x, err1 := decode(a, q)
	y, err2 := decode(b, q)
	switch {
	case err1 != nil && err2 != nil:
		return nil, err1
	case err1 != nil:
		return b, nil
	case err2 != nil:
		return a, nil
	}
	for _, s := range y {
		i := slices.IndexFunc(x, func(t *section) bool { return t.w == s.w })
		if i < 0 {
			x = append(x, s)
			continue
		}
		t := x[i]
		// Of the same length, the one with more forgotten.
		if s.end() > t.end() || s.end() == t.end() && shorter(encode([]*section{s}), encode([]*section{t})) {
			x[i] = s
		}
	}
	slices.SortFunc(x, func(a, b *section) int { return strings.Compare(a.w.name, b.w.name) })
	return encode(x), nil
}

func shorter(a, b []byte) bool {
	return cmp.Or(cmp.Compare(len(a), len(b)), bytes.Compare(a, b)) < 0
}
