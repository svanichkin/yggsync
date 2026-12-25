package yggsync

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// as has the device's source be another kind of one.
func as(d *device, f func(*memory) Source) *device {
	d.t.Helper()
	d.as = f
	d.restart()
	return d
}

func behind(d, of *device) bool {
	for _, s := range of.Status("c") {
		if s.Device == d.Address() {
			return s.Behind
		}
	}
	return true
}

// TestConfirmedOnDisk: the others are told that an item is here only when it
// is on the disk; and the power gone, no old content goes back to them.
func TestConfirmedOnDisk(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), as(newDevice(t, "B", Options{}), func(m *memory) Source { return flushing{m} })
	together(a, b)
	a.put("k", "one")
	mustMeet(t, a, b)
	if behind(b, a) {
		t.Fatal("b has it on the disk and is not believed")
	}
	a.put("k", "two")
	b.src.noSync = errors.New("the disk is full")
	if _, err := meet(a, b, 0); err == nil {
		t.Fatal("no error of a flush that failed")
	}
	if !behind(b, a) || len(a.Copies("c", "k")) != 0 {
		t.Fatal("b has told of what is not on its disk")
	}
	b.src.noSync = nil
	b.crash()
	want(t, b, map[string]string{"k": "one"})
	settle(t, []*device{a, b})
	want(t, a, map[string]string{"k": "two"})
	want(t, b, map[string]string{"k": "two"})
	if behind(b, a) || !slices.Equal(a.Copies("c", "k"), []string{b.Address()}) {
		t.Fatal("b has it by now")
	}
}

// TestIgnored: a rule deletes nothing, and once gone, all is caught up with.
func TestIgnored(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	together(a, b, c)
	a.put("x.tmp", "one")
	a.put("x", "one")
	settle(t, []*device{a, b, c})
	b.src.rule = func(key string) error {
		if strings.HasSuffix(key, ".tmp") {
			return ErrIgnored
		}
		return nil
	}
	b.scan()
	b.restart()
	mustMeet(t, a, b)
	want(t, a, map[string]string{"x.tmp": "one", "x": "one"})
	a.put("x.tmp", "two")
	a.put("y.tmp", "two")
	mustMeet(t, a, b)
	want(t, b, map[string]string{"x.tmp": "one", "x": "one"})
	if len(a.Copies("c", "y.tmp")) != 0 || len(a.Copies("c", "x.tmp")) != 0 {
		t.Fatal("b keeps neither")
	}
	if got := a.Copies("c", "x"); !slices.Contains(got, b.Address()) {
		t.Fatal("b keeps x")
	}
	d := newDevice(t, "D", Options{}) // b does not tell of what it no more looks after
	mustMeet(t, b, d)
	want(t, d, map[string]string{"x": "one"})
	// What b left out, c has not got through it.
	mustMeet(t, b, c)
	mustMeet(t, a, b) // it brings what c says
	if !behind(c, a) {
		t.Fatal("c is taken to have what b left out")
	}
	b.src.rule = nil
	b.scan()
	settle(t, []*device{a, b, c})
	want(t, b, map[string]string{"x.tmp": "two", "y.tmp": "two", "x": "one"})
	if len(a.Copies("c", "y.tmp")) != 2 {
		t.Fatal("both keep it by now")
	}
}

// TestRuleGoneMeanwhile: the rule goes while the others are read: what was
// passed over is not forgotten.
func TestRuleGoneMeanwhile(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	rule := true
	b.src.rule = func(key string) error {
		if rule && key == "x.tmp" {
			return ErrIgnored
		}
		return nil
	}
	a.put("x.tmp", "one")
	mustMeet(t, a, b)
	b.src.fail = func(string) error {
		if rule {
			rule = false
			b.collection("c").idx.readAnew()
		}
		return nil
	}
	a.put("y", "one")
	mustMeet(t, a, b)
	want(t, b, map[string]string{"x.tmp": "one", "y": "one"})
}

// TestIgnoredDeleted: what went while a rule was on it is no deletion.
func TestIgnoredDeleted(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	a.put("x", "one")
	mustMeet(t, a, b)
	b.src.rule = func(string) error { return ErrIgnored }
	b.scan()
	b.src.delete("x")
	b.scan()
	b.src.rule = nil
	b.scan()
	settle(t, []*device{a, b})
	want(t, a, map[string]string{"x": "one"})
	want(t, b, map[string]string{"x": "one"})
	// And one deleted there is, though ignored here, known of.
	b.src.rule = func(string) error { return ErrIgnored }
	a.put("y", "1")
	a.del("y")
	mustMeet(t, a, b)
	if !b.collection("c").idx.entries["y"].Deleted {
		t.Fatal("the mark did not come")
	}
}

// TestAway: a disk not connected is waited for: nothing goes either way.
func TestAway(t *testing.T) {
	var mu sync.Mutex
	var told []error
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	b.cfg.OnError = func(_, _ string, err error) { mu.Lock(); told = append(told, err); mu.Unlock() }
	b.restart()
	together(a, b)
	a.put("k", "one")
	mustMeet(t, a, b)
	b.src.rule, b.src.noList = func(string) error { return ErrAway }, ErrAway
	if err := b.Scan(context.Background(), "c"); !errors.Is(err, ErrAway) || !b.Waiting("c") {
		t.Fatal(err)
	}
	a.put("k", "two")
	mustMeet(t, a, b)
	want(t, a, map[string]string{"k": "two"})
	if !behind(b, a) {
		t.Fatal("b has not got it")
	}
	b.src.rule, b.src.noList = nil, nil
	b.scan()
	if b.Waiting("c") {
		t.Fatal("it is back")
	}
	mustMeet(t, a, b)
	want(t, b, map[string]string{"k": "two"})

	// Gone in the middle of taking, no scan having told.
	a.put("k", "three")
	b.src.rule = func(string) error { return ErrAway }
	mustMeet(t, a, b)
	if !b.Waiting("c") || !behind(b, a) {
		t.Fatal("it is away")
	}
	b.src.rule = nil
	b.scan()
	mustMeet(t, a, b)
	want(t, b, map[string]string{"k": "three"})
	if len(told) != 0 {
		t.Fatal("waiting is no error: ", told)
	}
}

// TestUnshare: when it returns the source is left alone; shared again it goes on.
func TestUnshare(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	a.put("k", "one")
	mustMeet(t, a, b)
	if err := b.Unshare("c"); err != nil {
		t.Fatal(err)
	}
	if b.Unshare("c") == nil || b.Scan(context.Background(), "c") == nil {
		t.Fatal("it is shared no more")
	}
	a.put("k", "two")
	mustMeet(t, a, b)
	if err := b.Share("c", b.src, Options{}); err != nil {
		t.Fatal(err)
	}
	want(t, b, map[string]string{"k": "one"})
	mustMeet(t, a, b)
	want(t, b, map[string]string{"k": "two"})
	if len(b.Items("c")) != 1 {
		t.Fatal(b.Items("c"))
	}
}

// TestAnew: a source that lost its items gets them from the others, and
// deletes nothing there.
func TestAnew(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	a.put("k", "one")
	b.put("l", "one")
	settle(t, []*device{a, b})
	if err := b.Unshare("c"); err != nil {
		t.Fatal(err)
	}
	b.src.delete("k")
	b.src.delete("l")
	if err := b.Share("c", b.src, Options{Anew: true}); err != nil {
		t.Fatal(err)
	}
	b.scan()
	settle(t, []*device{a, b})
	want(t, a, map[string]string{"k": "one", "l": "one"})
	checkHistory(t, b)
}

// TestRenamed: another name for a large item sends its record alone, whichever
// of the two comes first; and so does a copy of a small one.
func TestRenamed(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	big, small := noise(3<<20), noise(100<<10)
	a.put("m-big", big)
	a.put("small", small)
	mustMeet(t, a, b)
	for _, to := range []string{"a-big", "z-big"} {
		a.src.write(to, big, a.clock())
		a.src.delete("m-big")
		a.src.delete("a-big-was")
		a.scan()
		if n := mustMeet(t, a, b); n > 50<<10 {
			t.Fatalf("%s: %d bytes went", to, n)
		}
	}
	a.put("copy", small)
	if n := mustMeet(t, a, b); n > 20<<10 {
		t.Fatalf("a copy: %d bytes went", n)
	}
	a.put("part", strings.Repeat("new ", 1<<18)+big[1<<20:]) // blocks of another large one
	if n := mustMeet(t, a, b); n > 1<<20+100<<10 {
		t.Fatalf("a third is new: %d bytes went", n)
	}
}

// TestSmallInMemory: nothing of a small item is ever in a file of the core's.
func TestSmallInMemory(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	a.put("token", noise(200<<10))
	tmp := filepath.Join(b.cfg.Dir, "tmp")
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	mustMeet(t, a, b)
	if _, err := os.Stat(tmp); err == nil {
		t.Fatal("it went through a file")
	}
	a.put("big", noise(2<<20)) // the folder is made when it is needed
	mustMeet(t, a, b)
	if fs, err := os.ReadDir(tmp); err != nil || len(fs) != 0 {
		t.Fatal(fs, err)
	}
}

// staging is one that takes large items in files of its own.
type staging struct {
	*memory
	files  map[string]*stagedMem
	clones bool
	wrote  *int64
}

type stagedMem struct {
	mu    sync.Mutex
	b     []byte
	wrote *int64
	of    staging
	name  string
}

func (s *stagedMem) ReadAt(b []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.NewReader(s.b).ReadAt(b, off)
}

func (s *stagedMem) WriteAt(b []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	*s.wrote += int64(len(b))
	return copy(s.b[off:], b), nil
}

func (s *stagedMem) Truncate(n int64) error {
	s.b = append(s.b, make([]byte, max(0, n-int64(len(s.b))))...)[:n]
	return nil
}
func (s *stagedMem) Close() error  { return nil }
func (s *stagedMem) Remove() error { delete(s.of.files, s.name); return nil }

func (s staging) Stage(it Item, id, like string) (Staged, error) {
	f := s.files[it.Key+id]
	if f == nil {
		f = &stagedMem{wrote: s.wrote, of: s, name: it.Key + id}
		if s.clones {
			f.b = bytes.Clone(s.items[like].data)
		}
		s.files[it.Key+id] = f
	}
	return f, nil
}

func (s staging) PutStaged(it Item, f Staged, old string) (Item, error) {
	return s.Put(it, bytes.NewReader(f.(*stagedMem).b), old)
}

// TestStaged: a large item is put together in the source's file, where only
// the blocks that are other ones are written; one cut off goes on.
func TestStaged(t *testing.T) {
	a, b := newDevice(t, "A", Options{Merge: mergeWords}), newDevice(t, "B", Options{Merge: mergeWords})
	var wrote int64
	src := staging{b.src, map[string]*stagedMem{}, true, &wrote}
	as(b, func(*memory) Source { return src })
	together(a, b)
	big := noise(4 << 20)
	a.put("big", big)
	if _, err := meet(a, b, 2<<20); err == nil {
		t.Fatal("not cut")
	}
	mustMeet(t, a, b)
	if wrote > 4<<20+1<<20 {
		t.Fatalf("%d written", wrote)
	}
	wrote = 0
	a.put("big", big[:1<<20]+"changed"+big[1<<20+7:])
	mustMeet(t, a, b)
	if wrote > 128<<10 || len(src.files) != 0 {
		t.Fatalf("%d written, %d left", wrote, len(src.files))
	}
	if a.src.all()["big"] != b.src.all()["big"] {
		t.Fatal("not the same")
	}
}

// TestCopyRule: for each item its own rule, and no other item written over by
// the copy.
func TestCopyRule(t *testing.T) {
	opts := Options{Copy: func(earlier, later Item) string {
		if strings.HasPrefix(earlier.Key, "new") {
			return ""
		}
		return beside(earlier.Key, time.UnixMilli(earlier.Modified).UTC().Format(" (15h)"))
	}}
	a, b, c := newDevice(t, "A", opts), newDevice(t, "B", opts), newDevice(t, "C", opts)
	together(a, b, c)
	a.put("k (09h).txt", "another")
	settle(t, []*device{a, b, c})
	for i, d := range []*device{a, b, c} {
		d.skew = time.Duration(i) * time.Hour
		d.put("new.txt", d.name)
		d.put("k.txt", d.name)
	}
	settle(t, []*device{a, b, c})
	all := a.src.all()
	if all["new.txt"] != "|C" || all["k.txt"] != "|C" || all["k (08h).txt"] != "|A" || all["k (09h).txt"] != "|another" || len(all) != 5 {
		t.Fatal(all)
	}
	for k, v := range all {
		if v == "|B" && !strings.HasPrefix(k, "k (09h)-") {
			t.Fatal(all)
		}
	}
}

// TestMerges: only what is to be merged is, and is kept for it.
func TestMerges(t *testing.T) {
	opts := Options{Conflict: Newest, Merge: mergeWords, Merges: func(it Item) bool { return strings.HasSuffix(it.Key, ".txt") }}
	a, b := newDevice(t, "A", opts), newDevice(t, "B", opts)
	together(a, b)
	a.put("k.txt", "one two")
	a.put("k.bin", "one two")
	mustMeet(t, a, b)
	a.put("k.txt", "one two a")
	a.put("k.bin", "one two a")
	b.tick.Add(1000)
	b.put("k.txt", "b one two")
	b.put("k.bin", "b one two")
	settle(t, []*device{a, b})
	want(t, a, map[string]string{"k.txt": "a b one two", "k.bin": "b one two"})
	kept, _ := filepath.Glob(filepath.Join(a.cfg.Dir, "base", "*"+short("k.bin")+"*"))
	if len(kept) != 0 {
		t.Fatal("k.bin is kept for nothing")
	}
}

// TestOldStatement: one of v0.0.2 counts for the history, not as a copy.
func TestOldStatement(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	a.put("k", "one")
	mustMeet(t, a, b)
	c := a.collection("c")
	s := c.idx.seen[b.Address()]
	if s.Full == nil || len(a.Copies("c", "k")) != 1 {
		t.Fatal("b has said so")
	}
	s.At, s.Without = s.At+1, []string{"k"} // not what was signed
	s.Full = bytes.Clone(s.Full)
	if err := s.check(a.Node, "c"); err == nil {
		t.Fatal("a statement changed is taken")
	}
	s = c.idx.seen[b.Address()]
	s.Full = nil
	c.idx.seen[b.Address()] = s
	if behind(b, a) || len(a.Copies("c", "k")) != 0 {
		t.Fatal("it has taken all, and may have refused something")
	}
}

// TestInTheWay: a folder goes and a file of its name comes, in one page.
func TestInTheWay(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	var told []string
	b.cfg.OnError = func(_, key string, _ error) { told = append(told, key) }
	b.restart()
	together(a, b)
	a.put("d/x", "one")
	mustMeet(t, a, b)
	b.src.fail = func(key string) error {
		if _, err := b.src.Stat("d/x"); key == "d" && err == nil {
			return errors.New("a folder is there")
		}
		return nil
	}
	a.src.delete("d/x")
	a.put("d", "file")
	mustMeet(t, a, b)
	want(t, b, map[string]string{"d": "file"})
	if len(told) != 0 {
		t.Fatal(told)
	}
}

// One Sync is enough for both to have what came of a conflict, whichever of
// the two begins.
func TestSyncSettles(t *testing.T) {
	for _, first := range []int{0, 1} {
		ds := []*device{newDevice(t, "A", Options{}), newDevice(t, "B", Options{})}
		together(ds...)
		ds[0].put("k", "one")
		ds[1].put("k", "another")
		a, b := ds[first], ds[1-first]
		x, y := net.Pipe()
		ctx := context.Background()
		sa, sb := a.Connect(ctx, x, b.Address()), b.Connect(ctx, y, a.Address())
		if a.Address() > b.Address() { // it is the other's to settle
			if err := sa.Pull(ctx); err != nil {
				t.Fatal(err)
			}
			for e := range a.History() {
				if e.What == EventSettled {
					t.Fatal("both of the two settle it")
				}
			}
		}
		if err := sa.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		sa.Close()
		sb.Close()
		if !maps.Equal(a.src.all(), b.src.all()) {
			t.Fatal(a.src.all(), b.src.all())
		}
	}
}

// A content kept to merge from that the power cut short is not merged from.
func TestDamagedBase(t *testing.T) {
	a, b := newDevice(t, "A", Options{Merge: mergeWords}), newDevice(t, "B", Options{Merge: mergeWords})
	together(a, b)
	bases := 0
	for _, d := range []*device{a, b} {
		d.collection("c").opts.Merge = func(_ string, base, _, _ []byte) ([]byte, error) {
			if base != nil {
				bases++
			}
			return nil, ErrUnmerged
		}
	}
	for i, damage := range []bool{false, true} {
		k := strconv.Itoa(i)
		a.put(k, "one two")
		mustMeet(t, a, b)
		if damage {
			for _, d := range []*device{a, b} {
				all, _ := filepath.Glob(filepath.Join(d.cfg.Dir, "base", "*"))
				for _, p := range all {
					if err := os.Truncate(p, 34); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
		a.put(k, "1 two")
		b.put(k, "one 2")
		mustMeet(t, a, b)
		if bases != 1 {
			t.Fatal(damage, bases)
		}
	}
}
