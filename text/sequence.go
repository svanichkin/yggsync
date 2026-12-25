package text

import (
	"slices"
	"strings"
)

// The text is a list of characters, each with an id of its own for good, those
// deleted too. An insertion names the characters it was made between, so it
// has one place on every device, whatever came there meanwhile and in what
// order it all arrives (the YATA algorithm, as Yjs has it). Characters
// inserted together are kept together, in spans.

// id is of a character: by which writer, and its number with that one.
type id struct {
	w *writer // nil: none, the edge of the text
	n uint32
}

func (a id) plus(n int) id { return id{a.w, a.n + uint32(n)} }

// writer is one run of a program: it writes from 0 on, and never again
// after its end. So no two make the same id, not after a backup was put back
// or a whole computer copied either.
type writer struct {
	name  string
	spans []*span // by number; those of its numbers that are no characters are not there
	next  uint32  // all before it is here
}

type span struct {
	id
	size        int
	left, right id     // what it was inserted between
	text        []rune // nil if dead
	dead        bool
	prev, after *span
}

func (s *span) last() id { return s.plus(s.size - 1) }

func (s *span) live() int {
	if s.dead {
		return 0
	}
	return s.size
}

// Edit is a change of the text: Del characters are deleted at Pos, then Ins is
// put there. Characters are Unicode's code points (Go's runes). In a list each
// is of the text the one before left.
type Edit struct {
	Pos, Del int
	Ins      string
}

type sequence struct {
	writers map[string]*writer
	first   *span
	size    int // of the text

	told  bool // edits are noted
	edits []Edit
}

func newSequence() *sequence { return &sequence{writers: map[string]*writer{}} }

func (q *sequence) writer(name string) *writer {
	w := q.writers[name]
	if w == nil {
		w = &writer{name: name}
		q.writers[name] = w
	}
	return w
}

func (q *sequence) String() string {
	var b strings.Builder
	for s := q.first; s != nil; s = s.after {
		b.WriteString(string(s.text))
	}
	return b.String()
}

// index is of the span the character is in, in its writer's spans.
func (a id) index() (int, bool) {
	return slices.BinarySearchFunc(a.w.spans, a.n, func(s *span, n uint32) int {
		switch {
		case n < s.n:
			return 1
		case n >= s.n+uint32(s.size):
			return -1
		}
		return 0
	})
}

func (a id) known() bool {
	if a.w == nil {
		return true
	}
	_, ok := a.index()
	return ok
}

func (a id) span() *span {
	i, _ := a.index()
	return a.w.spans[i]
}

// starting is the span that begins with the character, cut out if need be.
func (q *sequence) starting(a id) *span {
	i, _ := a.index()
	s := a.w.spans[i]
	at := int(a.n - s.n)
	if at == 0 {
		return s
	}
	t := &span{id: a, size: s.size - at, left: a.plus(-1), right: s.right, dead: s.dead, prev: s, after: s.after}
	if !s.dead {
		t.text = slices.Clone(s.text[at:])
		s.text = s.text[:at:at]
	}
	s.size = at
	if t.after != nil {
		t.after.prev = t
	}
	s.after = t
	a.w.spans = slices.Insert(a.w.spans, i+1, t)
	return t
}

// ending is the span that ends with the character.
func (q *sequence) ending(a id) *span {
	s := a.span()
	if a != s.last() {
		q.starting(a.plus(1))
	}
	return s
}

func (q *sequence) pos(s *span) (n int) {
	for t := q.first; t != s; t = t.after {
		n += t.live()
	}
	return n
}

// insert puts s in its place. What it was between is known.
func (q *sequence) insert(s *span) {
	var left, right *span
	if s.left.w != nil {
		left = q.ending(s.left)
	}
	if s.right.w != nil {
		right = q.starting(s.right)
	}
	next := func(l *span) *span {
		if l == nil {
			return q.first
		}
		return l.after
	}
	// Others may have been put in the same place: which goes first is the
	// same on all the devices.
	if next(left) != right {
		before, unsure := map[*span]bool{}, map[*span]bool{}
		for o := next(left); o != nil && o != right; o = o.after {
			before[o], unsure[o] = true, true
			if o.left == s.left {
				if o.w.name < s.w.name {
					left = o
					clear(unsure)
				} else if o.right == s.right {
					break
				}
			} else if o.left.w != nil && before[o.left.span()] {
				if !unsure[o.left.span()] {
					left = o
					clear(unsure)
				}
			} else {
				break
			}
		}
	}
	s.prev, s.after = left, next(left)
	if left == nil {
		q.first = s
	} else {
		left.after = s
	}
	if s.after != nil {
		s.after.prev = s
	}
	s.w.spans = append(s.w.spans, s)
	q.size += s.live()
	if q.told && !s.dead {
		q.note(Edit{Pos: q.pos(s), Ins: string(s.text)})
	}
	q.join(s)
}

// kill deletes size characters of a writer from a on.
func (q *sequence) kill(a id, size int) {
	for size > 0 {
		s := q.starting(a)
		if s.size > size {
			q.starting(a.plus(size))
		}
		size -= s.size
		a = a.plus(s.size)
		if s.dead {
			continue
		}
		if q.told {
			q.note(Edit{Pos: q.pos(s), Del: s.size})
		}
		q.size -= s.size
		s.dead, s.text = true, nil
		q.join(s)
	}
}

func (q *sequence) note(e Edit) {
	if n := len(q.edits); n > 0 {
		p := &q.edits[n-1]
		switch {
		case e.Del == 0 && e.Pos == p.Pos+len([]rune(p.Ins)):
			p.Ins += e.Ins
			return
		case e.Ins == "" && p.Ins == "" && e.Pos == p.Pos:
			p.Del += e.Del
			return
		}
	}
	q.edits = append(q.edits, e)
}

// join makes one of s and its neighbours, if they may as well have been.
func (q *sequence) join(s *span) {
	if s.after != nil {
		q.joinTwo(s, s.after)
	}
	if s.prev != nil {
		q.joinTwo(s.prev, s)
	}
}

func (q *sequence) joinTwo(a, b *span) {
	if a.w != b.w || b.id != a.plus(a.size) || b.left != a.last() || a.right != b.right || a.dead != b.dead {
		return
	}
	i, _ := b.index()
	a.w.spans = slices.Delete(a.w.spans, i, i+1)
	a.size += b.size
	if !a.dead {
		a.text = append(a.text, b.text...)
	}
	a.after = b.after
	if a.after != nil {
		a.after.prev = a
	}
}

// between is what the place pos of the text is between.
func (q *sequence) between(pos int) (left, right id) {
	if pos > 0 {
		s := q.first
		for ; pos > s.live(); s = s.after {
			pos -= s.live()
		}
		left = s.plus(pos - 1)
		if pos < s.size {
			return left, s.plus(pos)
		}
		if s.after != nil {
			right = s.after.id
		}
		return left, right
	}
	if q.first != nil {
		right = q.first.id
	}
	return left, right
}

// from is the ids of size characters of the text at pos.
func (q *sequence) from(pos, size int) (out []ids) {
	for s := q.first; size > 0; s = s.after {
		if pos >= s.live() {
			pos -= s.live()
			continue
		}
		n := min(size, s.size-pos)
		out = append(out, ids{s.plus(pos), n})
		size, pos = size-n, 0
	}
	return out
}
