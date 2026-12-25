package yggsync

import (
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// old is a device's items, and its own folder, as a backup has them.
type old struct {
	items map[string]memItem
	dir   string
}

func (d *device) backup() old {
	d.t.Helper()
	if err := d.Node.Close(); err != nil {
		d.t.Fatal(err)
	}
	b := old{maps.Clone(d.src.items), filepath.Join(d.t.TempDir(), "backup")}
	if err := os.CopyFS(b.dir, os.DirFS(d.cfg.Dir)); err != nil {
		d.t.Fatal(err)
	}
	d.open()
	return b
}

// restore puts the items back, and the node's folder too, or an empty one.
func (d *device) restore(b old, folder bool) {
	d.t.Helper()
	d.Node.Close()
	d.src.items = maps.Clone(b.items)
	d.cfg.Dir = d.t.TempDir()
	if folder {
		if err := os.CopyFS(d.cfg.Dir, os.DirFS(b.dir)); err != nil {
			d.t.Fatal(err)
		}
	}
	d.open()
}

// TestRestored: old items without the index that was with them are not taken
// for changes made on top of the later ones, whichever of the two settles.
func TestRestored(t *testing.T) {
	for _, names := range [][2]string{{"A", "B"}, {"B", "A"}} {
		for _, timed := range []bool{true, false} {
			for _, both := range []bool{true, false} { // whether b had a change too
				a, b := newDevice(t, names[0], Options{Conflict: Newest}), newDevice(t, names[1], Options{Conflict: Newest})
				together(a, b)
				put := func(d *device, k, v string) {
					at := time.UnixMilli(0)
					if timed {
						at = d.clock()
					}
					d.src.write(k, v, at)
					d.scan()
				}
				a.tick = b.tick
				put(a, "k", "one")
				put(a, "same", "1")
				mustMeet(t, a, b)
				was := a.backup()
				put(a, "k", "two")
				mustMeet(t, a, b)
				if both {
					put(b, "k", "three")
					mustMeet(t, a, b)
				}
				last := b.src.all()
				a.restore(was, false)
				a.scan()
				a.restart()
				a.scan()
				settle(t, []*device{a, b})
				if !maps.Equal(a.src.all(), last) || !maps.Equal(b.src.all(), last) {
					t.Fatalf("%v, timed %v: %v and %v, not %v", names, timed, a.src.all(), b.src.all(), last)
				}
				// What is changed from then on counts.
				put(a, "k", "four")
				put(a, "new", "1")
				settle(t, []*device{a, b})
				want(t, b, map[string]string{"k": "four", "same": "1", "new": "1"})
			}
		}
	}
}

// TestRestoredChange: a value of an unknown time changed after the restoring
// is a change as any other.
func TestRestoredChange(t *testing.T) {
	a, b := newDevice(t, "A", Options{Conflict: Newest}), newDevice(t, "B", Options{Conflict: Newest})
	a.tick = b.tick
	together(a, b)
	a.src.write("k", "one", time.UnixMilli(0))
	a.scan()
	was := a.backup()
	a.src.write("k", "two", time.UnixMilli(0))
	a.scan()
	mustMeet(t, a, b)
	a.restore(was, false)
	a.scan()
	a.src.write("k", "three", time.UnixMilli(0))
	a.scan()
	settle(t, []*device{a, b})
	want(t, a, map[string]string{"k": "three"})
	want(t, b, map[string]string{"k": "three"})
}

// TestIndexRestored: the index is an old one too: what is changed after it
// has the numbers the others have seen already, and still comes to them.
func TestIndexRestored(t *testing.T) {
	for _, names := range [][2]string{{"A", "B"}, {"B", "A"}} {
		a, b := newDevice(t, names[0], Options{Conflict: Newest}), newDevice(t, names[1], Options{Conflict: Newest})
		a.tick = b.tick
		together(a, b)
		a.put("k", "one")
		mustMeet(t, a, b)
		was := a.backup()
		for _, k := range []string{"l", "m", "n", "o"} {
			a.put(k, "one")
		}
		a.del("o")
		mustMeet(t, a, b)
		a.restore(was, true)
		a.scan()
		a.put("p", "new")
		settle(t, []*device{a, b})
		all := map[string]string{"k": "one", "l": "one", "m": "one", "n": "one", "p": "new"}
		want(t, a, all)
		want(t, b, all)
		epoch := a.collection("c").idx.epoch
		a.restart()
		a.scan()
		mustMeet(t, a, b)
		mustMeet(t, a, b)
		if a.collection("c").idx.epoch != epoch {
			t.Fatal("begun anew once more")
		}
	}
}

// TestIndexRestoredUnsaid: as TestIndexRestored, with nobody to have heard what
// the device said last, and a change made on top of the old item at once.
func TestIndexRestoredUnsaid(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	a.tick = b.tick
	together(a, b)
	a.put("k", "one")
	mustMeet(t, a, b)
	was := a.backup()
	a.put("k", "two")
	a.put("l", "two")
	mustMeet(t, a, b)
	b.collection("c").idx.seen = map[string]Seen{}
	a.restore(was, true)
	a.src.write("k", "three", a.clock()) // found as b's is taken
	settle(t, []*device{a, b})
	got := b.src.all()
	if got["k"] != "|three" || got["l"] != "|two" || len(got) != 3 {
		t.Fatal(got) // and the one written over is beside it
	}
}

// TestIndexRestoredBusy: so much was changed after it that its numbers have gone
// past those the others read: what the device said shows it, or with that
// lost, a change of its own that it does not know.
func TestIndexRestoredBusy(t *testing.T) {
	for _, said := range []bool{true, false} {
		a, b := newDevice(t, "A", Options{Conflict: Newest}), newDevice(t, "B", Options{Conflict: Newest})
		a.tick = b.tick
		together(a, b)
		a.put("k", "one")
		mustMeet(t, a, b)
		was := a.backup()
		a.put("l", "two")
		a.put("m", "two")
		if !said {
			a.put("k", "two")
		}
		mustMeet(t, a, b)
		if !said {
			b.collection("c").idx.seen = map[string]Seen{}
		}
		a.restore(was, true)
		for i := range 6 {
			a.put(strconv.Itoa(i), "new")
		}
		settle(t, []*device{a, b})
		if got := b.src.all(); len(got) != 9 {
			t.Fatal(said, got)
		}
	}
}
