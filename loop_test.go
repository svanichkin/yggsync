package yggsync

import (
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// rewriting is a source that changes what is put into it.
type rewriting struct {
	*memory
	to func(string) string
}

func (r rewriting) Put(it Item, f io.Reader, old string) (Item, error) {
	it, err := r.memory.Put(it, f, old)
	if err == nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		i := r.items[it.Key]
		if s := r.to(string(i.data)); s != string(i.data) {
			r.writeLocked(i.Item, []byte(s))
		}
	}
	return it, err
}

type errs struct {
	mu  sync.Mutex
	all []error
}

func (e *errs) add(_, _ string, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.all = append(e.all, err)
}
func (e *errs) loops() (n int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, err := range e.all {
		if errors.Is(err, ErrLoop) {
			n++
		}
	}
	return n
}

// loop is two devices, a's source changing with toA what comes, b's with toB.
func loop(t *testing.T, toA, toB func(string) string) (a, b *device, told *errs) {
	told = &errs{}
	a, b = newDevice(t, "A", Options{Conflict: Newest}), newDevice(t, "B", Options{Conflict: Newest})
	for d, to := range map[*device]func(string) string{a: toA, b: toB} {
		d.cfg.OnError = func(name, key string, err error) {
			d.Items(name) // as an app may
			told.add(name, key, err)
		}
		d.as = func(m *memory) Source { return rewriting{m, to} }
		d.restart()
	}
	a.tick = b.tick
	together(a, b)
	return a, b, told
}

func seq(d *device) uint64 {
	c := d.collection("c")
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.idx.seq
}

func rounds(t *testing.T, a, b *device, n int) (changes uint64) {
	before := seq(a) + seq(b)
	for range n {
		mustMeet(t, a, b)
		a.scan()
		b.scan()
	}
	return seq(a) + seq(b) - before
}

func setUnit(t *testing.T, d time.Duration) {
	was := loopUnit
	loopUnit = d
	t.Cleanup(func() { loopUnit = was })
}

// TestLoop: two sources that never agree do not go on for ever, and what the
// user changes goes at once.
func TestLoop(t *testing.T) {
	setUnit(t, time.Hour)
	a, b, told := loop(t, strings.ToUpper, strings.ToLower)
	a.put("k", "One")
	if n := rounds(t, a, b, 60); n > 50 {
		t.Fatalf("%d changes", n)
	}
	if n := rounds(t, a, b, 60); n != 0 || told.loops() == 0 {
		t.Fatalf("%d changes more, told %d times", n, told.loops())
	}
	for _, d := range []*device{b, a} { // one of the two waits
		was := seq(d)
		d.put("k", "two")
		if seq(d) == was {
			t.Fatal("the user's change waits")
		}
	}
	settleSoon(a, b)
	if strings.ToLower(b.src.all()["k"]) != "|two" {
		t.Fatal(b.src.all())
	}
	// It waits again; another item does not.
	rounds(t, a, b, 60)
	a.put("l", "x")
	mustMeet(t, a, b)
	if b.src.all()["l"] != "|x" {
		t.Fatal(b.src.all())
	}
	// Another device's change ends the waiting too, on both sides.
	for _, d := range []*device{a, b} {
		d.src.write("k", "by "+d.name, d.clock())
		d.scan()
		settleSoon(a, b)
		if x, y := strings.ToLower(a.src.all()["k"]), strings.ToLower(b.src.all()["k"]); x != "|by "+strings.ToLower(d.name) || x != y {
			t.Fatal(x, y)
		}
	}
	if err := a.Unshare("c"); err != nil {
		t.Fatal(err)
	}
}

func settleSoon(a, b *device) {
	for range 3 {
		_, _ = meet(a, b, 0)
	}
}

// TestLoopWaits: what waits goes by itself when its time comes.
func TestLoopWaits(t *testing.T) {
	setUnit(t, 20*time.Millisecond)
	a, b, told := loop(t, strings.ToUpper, strings.ToLower)
	a.put("k", "One")
	for range 100 {
		rounds(t, a, b, 1)
		if told.loops() > 0 {
			break
		}
	}
	before := seq(a) + seq(b)
	eventually(t, "the change that waited is told of", func() bool { return seq(a)+seq(b) > before })
}

// TestLoopGrows: each adds something: no content comes twice.
func TestLoopGrows(t *testing.T) {
	setUnit(t, time.Hour)
	more := func(s string) string { return s + "." }
	a, b, told := loop(t, more, more)
	a.put("k", "")
	rounds(t, a, b, 260)
	if n := rounds(t, a, b, 20); n != 0 || told.loops() == 0 {
		t.Fatal(n, told.loops())
	}
}

// TestLoopDeleted: one deletes what the other makes again.
func TestLoopDeleted(t *testing.T) {
	setUnit(t, time.Hour)
	a, b, told := loop(t, func(s string) string { return s }, func(s string) string { return s })
	a.put("k", "one")
	for range 40 {
		mustMeet(t, a, b)
		if _, ok := b.src.all()["k"]; ok {
			b.del("k")
		}
		mustMeet(t, a, b)
		if _, ok := a.src.all()["k"]; !ok {
			a.put("k", "one")
		}
	}
	if told.loops() == 0 {
		t.Fatal("not noticed")
	}
}

// TestNoLoop: people who change one item in turns are not held up, nor is an
// item changed to and fro slowly.
func TestNoLoop(t *testing.T) {
	setUnit(t, time.Hour)
	same := func(s string) string { return s }
	a, b, told := loop(t, same, same)
	for i := range 40 {
		d, o := a, b
		if i%2 == 1 {
			d, o = b, a
		}
		d.put("turns", strings.Repeat("x", i))
		d.put("switch", []string{"on", "off"}[i%2])
		mustMeet(t, a, b)
		if o.src.all()["switch"] != d.src.all()["switch"] {
			t.Fatal(i)
		}
		a.skew += 3 * time.Minute
		b.skew += 3 * time.Minute
	}
	if told.loops() != 0 {
		t.Fatal("taken for a loop")
	}
}

// TestLoopReadAgain: while a change waits, the others' indexes are read again
// from the start: what is known already does not let it go, what is new does.
func TestLoopReadAgain(t *testing.T) {
	setUnit(t, time.Hour)
	a, b, told := loop(t, strings.ToUpper, strings.ToLower)
	a.put("k", "One")
	rounds(t, a, b, 60)
	if told.loops() == 0 {
		t.Fatal("no loop")
	}
	waits := a
	if len(b.collection("c").turns) > 0 && b.collection("c").turns["k"].wait != nil {
		waits = b
	}
	was := seq(waits)
	c := waits.collection("c")
	c.mu.Lock()
	c.idx.readAnew()
	c.mu.Unlock()
	mustMeet(t, a, b)
	if seq(waits) != was {
		t.Fatal("let go by nothing new")
	}
	other := a
	if waits == a {
		other = b
	}
	other.put("k", "new")
	settleSoon(a, b)
	if got := strings.ToLower(waits.src.all()["k"]); got != "|new" {
		t.Fatal(got)
	}
}

// TestLoopOtherStamp: what waits is known by its content: with another stamp it waits
// on, and a content of the user's goes at once, though the stamp be the same.
func TestLoopOtherStamp(t *testing.T) {
	setUnit(t, time.Hour)
	waiting := func() (d, other *device, told *errs) {
		a, b, told := loop(t, strings.ToUpper, strings.ToLower)
		a.put("k", "One")
		rounds(t, a, b, 60)
		if b.turn("k") != nil && b.turn("k").wait != nil {
			return b, a, told
		}
		if a.turn("k") == nil || a.turn("k").wait == nil {
			t.Fatal("no loop")
		}
		return a, b, told
	}
	d, _, told := waiting()
	quietly := func(d *device, data, stamp string) {
		d.src.mu.Lock()
		it := d.src.items["k"]
		if data != "" {
			it.data, it.Size = []byte(data), int64(len(data))
		}
		it.Stamp = stamp
		d.src.items["k"] = it
		d.src.mu.Unlock()
	}
	was, n := seq(d), told.loops()
	for _, stamp := range []string{"w", "w" + Unsettled, "w" + Unsettled} {
		quietly(d, "", stamp)
		d.scan()
		if seq(d) != was || told.loops() != n || d.turn("k").wait == nil {
			t.Fatal("the same content no longer waits")
		}
	}
	quietly(d, "of the user", "w"+Unsettled)
	d.scan()
	if seq(d) == was || d.turn("k") != nil {
		t.Fatal("the user's waits")
	}
	// Changed back to what came, it waits for nothing.
	d, other, _ := waiting()
	was = seq(d)
	quietly(d, strings.TrimPrefix(other.src.all()["k"], "|"), "back")
	d.scan()
	if seq(d) != was || d.turn("k") != nil {
		t.Fatal("waits still", d.turn("k"))
	}
}

func (d *device) turn(key string) *turns {
	c := d.collection("c")
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.turns[key]
}
