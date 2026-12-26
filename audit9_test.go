package yggsync

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"maps"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// The journal's file could not be opened after a trim: it is again, for the next entry.
func TestJournalOpenedAgain(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("no such permissions")
	}
	a := newDevice(t, "A", Options{})
	j := a.journal
	add := func(key string) error {
		s := Signed{Collection: "c", Key: key, Version: Version{"w": 1}, By: a.address, Signer: a.public()}
		s.Sig = ed25519.Sign(a.key, s.message())
		return j.add(Event{At: 1, Change: s})
	}
	ok(t, add("1"), add("2"), add("3"))
	shut := func(file, dir os.FileMode) { ok(t, os.Chmod(j.path, file), os.Chmod(a.Dir(), dir)) }
	first := true
	err := j.trim(func(*Event) bool {
		if first {
			shut(0o400, 0o500)
			first = false
		}
		return true
	})
	defer shut(0o600, 0o700)
	if err == nil || j.f != nil {
		t.Fatal("it was opened: ", err)
	}
	if add("4") == nil || j.flush() == nil {
		t.Fatal("no error, and nothing is written")
	}
	shut(0o600, 0o700)
	ok(t, add("5"), j.flush())
	var keys []string
	for e, err := range a.History() {
		ok(t, err)
		keys = append(keys, e.Change.Key)
	}
	if strings.Join(keys, "") != "1235" {
		t.Fatal(keys)
	}
	ok(t, j.trim(func(*Event) bool { return true }), add("6"), a.Close())
	if add("7") == nil {
		t.Fatal("closed, and it is written to")
	}
	a.open()
	if n := len(events(t, a)); n != 2 {
		t.Fatal(n)
	}
}

// live is a source like a folder: what is read is what is there at that moment.
type live struct {
	*memory
	read func(key string, off int64) // before each reading
	put  func(key string)            // in the middle of what is put
	did  func(key string)            // after it
}

type liveContent struct {
	l   *live
	key string
}

func (liveContent) Close() error { return nil }

func (c liveContent) ReadAt(b []byte, off int64) (int, error) {
	if c.l.read != nil {
		c.l.read(c.key, off)
	}
	c.l.mu.Lock()
	defer c.l.mu.Unlock()
	return bytes.NewReader(c.l.items[c.key].data).ReadAt(b, off)
}

func (l *live) Open(key string) (Content, error) {
	if _, err := l.memory.Open(key); err != nil {
		return nil, err
	}
	return liveContent{l, key}, nil
}

func (l *live) Put(it Item, r io.Reader, old string) (Item, error) {
	if l.put != nil {
		head := make([]byte, min(it.Size, 1000))
		if _, err := io.ReadFull(r, head); err != nil {
			return Item{}, err
		}
		l.put(it.Key)
		r = io.MultiReader(bytes.NewReader(head), r)
	}
	it, err := l.memory.Put(it, r, old)
	if err == nil && l.did != nil {
		l.did(it.Key)
	}
	return it, err
}

func newLive(t *testing.T, name string, o Options) (*device, *live) {
	l := &live{}
	d := newDevice(t, name, o)
	ok(t, d.Close())
	d.as = func(m *memory) Source { l.memory = m; return l }
	d.open()
	return d, l
}

const longSize = 3 << 20

func long(c string) string { return strings.Repeat(c, longSize) }

// soon fails if f takes long.
func soon(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { f(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("it waits: " + what)
	}
}

// As a long item is read, the rest of its collection goes on.
func TestLongHoldsNothing(t *testing.T) {
	a, l := newLive(t, "A", Options{})
	b := newDevice(t, "B", Options{})
	together(a, b)
	a.put("small", "1")
	in, on := make(chan struct{}), make(chan struct{})
	var once sync.Once
	l.read = func(key string, _ int64) {
		if key == "long" {
			once.Do(func() { close(in); <-on })
		}
	}
	a.src.write("long", long("a"), a.clock())
	scanned := make(chan error, 1)
	go func() { scanned <- a.Scan(t.Context(), "c") }()
	<-in
	soon(t, "Items", func() {
		if all := a.Items("c"); len(all) != 1 {
			t.Error(all)
		}
		a.Status("c")
	})
	a.src.write("small", "2", a.clock())
	soon(t, "Changed", func() { ok(t, a.Changed(t.Context(), "c", "small")) })
	soon(t, "an exchange", func() { mustMeet(t, a, b) })
	want(t, b, map[string]string{"small": "2"})
	close(on)
	ok(t, <-scanned)
	mustMeet(t, a, b)
	want(t, b, map[string]string{"small": "2", "long": long("a")})
}

// A long item changed as it is read is read again; changed each time, it is left for
// the next Scan, and nothing wrong is said of it.
func TestLongChangedAsRead(t *testing.T) {
	a, l := newLive(t, "A", Options{})
	for _, times := range []int{1, 2, 3} {
		n := 0
		l.read = func(_ string, off int64) {
			if off == 0 && n < times {
				n++
				a.src.write("long", long(string(rune('a'+n))), a.clock())
			}
		}
		a.src.write("long", long("a"), a.clock())
		a.scan()
		it, known := a.Item("c", "long")
		now, err := l.Stat("long")
		ok(t, err)
		if (known && it.Stamp == now.Stamp) != (times < 3) {
			t.Fatal(times, known, it.Stamp, now.Stamp)
		}
		l.read = nil
		a.scan()
		ok(t, a.Verify(t.Context()))
		if it, _ := a.Item("c", "long"); it.Stamp == "" {
			t.Fatal("not known")
		}
	}
}

// conflict is a, of the two the one that settles, and b, with a long item changed on
// both, a's earlier or later.
func conflict(t *testing.T, earlier bool) (a, b *device, l *live) {
	names := []string{"A", "B"}
	if AddressOf(keyOf("A").Public().(ed25519.PublicKey)) > AddressOf(keyOf("B").Public().(ed25519.PublicKey)) {
		names = []string{"B", "A"}
	}
	a, l = newLive(t, names[0], Options{Conflict: KeepBoth})
	b = newDevice(t, names[1], Options{Conflict: KeepBoth})
	together(a, b)
	if earlier {
		b.tick.Store(1000)
	} else {
		a.tick.Store(1000)
	}
	a.put("long", long("a"))
	b.put("long", long("b"))
	return a, b, l
}

func isCopy(key string) bool { return strings.Contains(key, ".conflict-") }

func contents(d *device) string {
	var all []string
	for k, v := range d.src.all() {
		v = strings.TrimPrefix(v, "|")
		if v != strings.Repeat(v[:1], longSize) {
			return k + " is torn"
		}
		all = append(all, v[:1])
	}
	for i := range all { // few
		for j := range all[:i] {
			if all[i] < all[j] {
				all[i], all[j] = all[j], all[i]
			}
		}
	}
	return strings.Join(all, "")
}

// The side of a conflict that lost is put beside with no lock held: the collection goes
// on, Close does not wait for all of it, and what is changed meanwhile does not get
// into it.
func TestLongPutBeside(t *testing.T) {
	for _, earlier := range []bool{true, false} {
		a, b, l := conflict(t, earlier)
		asked := 0
		l.put = func(key string) {
			if isCopy(key) {
				asked++
				soon(t, "Items", func() { a.Items("c") })
			}
		}
		settle(t, []*device{a, b})
		if got := contents(a); got != "ab" || asked != 1 {
			t.Fatal(earlier, got, asked)
		}

		a, b, l = conflict(t, earlier)
		closed := make(chan error, 1)
		n := a.Node
		l.put = func(key string) {
			if isCopy(key) {
				go func() { closed <- n.Close() }()
				c := n.cols["c"]
				eventually(t, "closing", c.uses.ended)
			}
		}
		_, _ = meet(a, b, 0)
		ok(t, <-closed)
		if got := contents(a); len(got) != 1 {
			t.Fatal("copied to the end: ", got)
		}
		l.put = nil
		a.open()
		settle(t, []*device{a, b})
		if got := contents(b); got != "ab" {
			t.Fatal(earlier, got)
		}

		a, b, l = conflict(t, earlier)
		var once sync.Once
		l.put = func(key string) {
			if isCopy(key) {
				once.Do(func() { a.src.write("long", long("c"), a.clock().Add(time.Hour)) })
			}
		}
		_, _ = meet(a, b, 0)
		l.put = nil
		a.scan()
		settle(t, []*device{a, b})
		if got := contents(b); got != "bc" && (earlier || got != "abc") { // a was the user's own to write over
			t.Fatal(earlier, got)
		}

		// Changed after the copy: another side may have lost by now.
		a, b, l = conflict(t, earlier)
		var after sync.Once
		l.did = func(key string) {
			if isCopy(key) {
				after.Do(func() { a.src.write("long", long("c"), a.clock().Add(time.Hour)) })
			}
		}
		_, _ = meet(a, b, 0)
		l.did = nil
		a.scan()
		settle(t, []*device{a, b})
		if got := contents(b); got != map[bool]string{true: "abc", false: "bc"}[earlier] {
			t.Fatal(earlier, got)
		}
	}
}

// wholly gives the bytes of the record, or ErrChanged.
func TestWholly(t *testing.T) {
	for _, size := range []int64{0, 1, minBlock, minBlock + 1, 5*minBlock - 1} {
		data := []byte(noise(int(size)))
		blocks, err := hashBlocks(bytes.NewReader(data), size)
		ok(t, err)
		r := &Record{Size: size, Blocks: blocks}
		read := func(b []byte) ([]byte, error) { return io.ReadAll(newWholly(bytes.NewReader(b), r)) }
		if got, err := read(append(bytes.Clone(data), "more"...)); err != nil || !bytes.Equal(got, data) {
			t.Fatal(size, len(got), err)
		}
		if size == 0 {
			continue
		}
		if _, err := read(data[:size-1]); !errors.Is(err, ErrChanged) {
			t.Fatal(size, err)
		}
		data[size-1]++
		if _, err := read(data); !errors.Is(err, ErrChanged) {
			t.Fatal(size, err)
		}
	}
	if _, err := io.ReadAll(newWholly(errReader{}, &Record{Size: 1, Blocks: make([]byte, 32)})); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, context.Canceled }

// Of an item damaged on the disk, whose bytes are other ones and nothing says so, a
// conflict is settled all the same: what is left of it is put beside, and it is not
// merged.
func TestDamagedInConflict(t *testing.T) {
	for name, o := range map[string]Options{
		"beside": {Conflict: KeepBoth},
		"merged": {Conflict: KeepBoth, Merge: func(_ string, _, a, b []byte) ([]byte, error) { return append(bytes.Clone(a), b...), nil }},
		"newest": {Conflict: Newest, Merge: func(_ string, _, a, b []byte) ([]byte, error) { return append(bytes.Clone(a), b...), nil }},
	} {
		for _, both := range []string{"A", "B"} {
			t.Run(name+both, func(t *testing.T) {
				a, b := newDevice(t, "A", o), newDevice(t, "B", o)
				together(a, b)
				b.tick.Store(1000)
				a.put("k", "earlier")
				b.put("k", "later")
				d := map[string]*device{"A": a, "B": b}[both]
				it := d.src.items["k"]
				it.data = []byte(strings.Repeat("?", len(it.data)))
				d.src.items["k"] = it
				for range 3 {
					_, _ = meet(a, b, 0)
				}
				all, other := a.src.all(), b.src.all()
				if d == b { // the one that stays: it is given to nobody, and is as it was signed
					return
				}
				want := map[string]string{"k": "|later"}
				if name != "newest" {
					for k := range all {
						if isCopy(k) {
							want[k] = "|???????"
						}
					}
				}
				if !maps.Equal(all, want) || !maps.Equal(other, want) || (len(want) == 2) != (name != "newest") {
					t.Fatal(all, other)
				}
			})
		}
	}
}
