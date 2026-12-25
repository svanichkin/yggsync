package cases

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"testing"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/folder"
)

// All that was done on one while the other was off comes when it is on.
func TestOffMeanwhile(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		for _, k := range []string{"changed", "deleted", "renamed", "same"} {
			a.put(k, k)
		}
		settle(a, b)
		b.off()
		a.put("changed", "once")
		a.scan()
		a.put("changed", "twice")
		a.del("deleted")
		a.rename("renamed", "other")
		a.put("new", "new")
		a.scan()
		a.put("made and deleted", "1")
		a.scan()
		a.del("made and deleted")
		a.scan()
		b.on(false)
		want(t, m{"changed": "twice", "other": "renamed", "new": "new", "same": "same"}, a, b)
	})
}

// Changed on both with both programs off: what differs comes together.
func TestBothOff(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		for _, k := range []string{"a", "b", "gone from a", "gone from b"} {
			a.put(k, k)
		}
		settle(a, b)
		a.off()
		b.off()
		a.put("a", "by a")
		a.del("gone from a")
		a.put("new a", "1")
		b.put("b", "by b")
		b.del("gone from b")
		b.put("new b", "1")
		a.on(false)
		b.on(false)
		want(t, m{"a": "by a", "b": "by b", "new a": "1", "new b": "1"}, a, b)
	})
}

// Two that never meet have all through a third.
func TestThroughThird(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, c *device) {
		b := newDevice(t, "third", files, rule{})
		know(t, a, b, c)
		a.put("x", "by a")
		c.put("y", "by c")
		meet(a, b)
		meet(b, c)
		meet(a, b)
		for _, d := range []*device{a, b, c} {
			if got := d.notes(); !maps.Equal(got, m{"x": "by a", "y": "by c"}) {
				t.Fatal(d.name, got)
			}
		}
		c.del("x")
		meet(b, c)
		meet(a, b)
		want(t, m{"y": "by c"}, a, b, c)
	})
}

// The same done on both is no conflict.
func TestSameOnBoth(t *testing.T) {
	pairs(t, rule{conflict: folder.KeepBoth}, func(t *testing.T, a, b *device) {
		a.put("x", "1")
		a.put("y", "1")
		settle(a, b)
		for _, d := range []*device{a, b} {
			d.put("x", "2")
			d.put("new", "1")
			d.del("y")
			later()
		}
		want(t, m{"x": "2", "new": "1"}, a, b)
	})
}

// The folder or the database is gone at once: nothing is deleted on the other
// one; told to begin anew, all is had back.
func TestLost(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		a.put("x", "1")
		a.put("y", "1")
		settle(a, b)
		// While it runs.
		broken := fmt.Errorf("no disk: %w", yggsync.ErrAway)
		var err error
		if b.kind == files {
			must(t, os.RemoveAll(b.dir))
			err = b.f.Scan(ctx)
		} else {
			b.db.fail(broken)
			err = b.s.Scan(ctx)
		}
		if !errors.Is(err, yggsync.ErrAway) {
			t.Fatal(err)
		}
		a.put("x", "2")
		a.scan()
		_, err = talk(a, b, whole, whole)
		must(t, err)
		if got := a.notes(); !maps.Equal(got, m{"x": "2", "y": "1"}) {
			t.Fatal("deleted on the other one: ", got)
		}
		// And after a start with nothing in its place.
		b.off()
		if b.kind == files {
			must(t, os.Mkdir(b.dir, 0o777))
			b.n = nodeTelling(t, b, &problems{})
			must(t, b.share(false))
			_, err = talk(a, b, whole, whole)
			must(t, err)
			if !b.f.Waiting() || len(b.files()) != 0 {
				t.Fatal("an empty folder is taken for the one there was")
			}
			b.off()
			b.on(true) // the user says so
		} else {
			b.db = newTable()
			b.on(false) // an empty database is known for a lost one
		}
		b.put("z", "1")
		want(t, m{"x": "2", "y": "1", "z": "1"}, a, b)
	})
}

// The disk is back with what was changed on it meanwhile.
func TestBack(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		a.put("x", "1")
		a.put("y", "1")
		settle(a, b)
		if b.kind == files {
			must(t, os.Rename(b.dir, b.dir+"-away"))
			_ = b.f.Scan(ctx)
		} else {
			b.db.fail(yggsync.ErrAway)
			_ = b.s.Scan(ctx)
		}
		a.put("x", "2")
		a.scan()
		_, err := talk(a, b, whole, whole)
		must(t, err)
		if b.kind == files {
			must(t, os.Rename(b.dir+"-away", b.dir))
		} else {
			b.db.fail(nil)
		}
		b.put("y", "2")
		want(t, m{"x": "2", "y": "2"}, a, b)
	})
}

// Put back as it was some time ago, with the program's own folder or without:
// what is newer on the other one stays, and what is changed then counts.
func TestFromBackup(t *testing.T) {
	for i := range 4 {
		own := i < 2
		t.Run(fmt.Sprintf("own folder %v, times %v", own, i%2 == 0), func(t *testing.T) {
			pairs(t, rule{}, func(t *testing.T, a, b *device) {
				if noTimes := i%2 == 1; noTimes {
					for _, d := range []*device{a, b} {
						d.off()
						d.noTimes = true
						d.on(false)
					}
				}
				a.put("x", "old")
				a.put("same", "1")
				settle(a, b)
				a.off()
				saved := t.TempDir()
				rows, at := maps.Clone(a.db.rows), maps.Clone(a.db.at)
				must(t, os.CopyFS(saved+"/dir", os.DirFS(a.dir)), os.CopyFS(saved+"/core", os.DirFS(a.core)))
				times := map[string]os.FileInfo{}
				if a.kind == files {
					for k := range a.files() {
						times[k] = get(os.Stat(a.path(k)))
					}
				}
				a.on(false)
				later()
				a.put("x", "new")
				a.put("made after", "1")
				settle(a, b)
				b.put("by b", "1")
				settle(a, b)
				a.off()

				a.core, a.dir, a.db = t.TempDir(), saved+"/dir", &table{rows: rows, at: at}
				if own {
					a.core = saved + "/core"
				}
				for k, fi := range times {
					must(t, os.Chtimes(a.path(k), fi.ModTime(), fi.ModTime()))
				}
				a.on(false)
				know(t, a, b)
				want(t, m{"x": "new", "same": "1", "made after": "1", "by b": "1"}, a, b)
				later()
				a.put("x", "newer")
				a.del("same")
				want(t, m{"x": "newer", "made after": "1", "by b": "1"}, a, b)
			})
		})
	}
}

// Three of any kind do anything, are off, meet as it happens and are cut off:
// in the end all have the same.
func TestAnything(t *testing.T) {
	t.Parallel()
	for seed := range uint64(24) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 7))
			policy := rule{conflict: folder.Conflict(seed % 3)}
			var ds []*device
			for i := range 3 {
				ds = append(ds, newDevice(t, fmt.Sprint(i), kind(r.IntN(2)), policy))
			}
			know(t, ds...)
			for step := range 60 {
				d := ds[r.IntN(3)]
				k := fmt.Sprint("n", r.IntN(5))
				_, there := d.notes()[k]
				switch r.IntN(8) {
				case 0, 1, 2:
					d.put(k, fmt.Sprint(step))
				case 3:
					if there {
						d.del(k)
					}
				case 4:
					if to := fmt.Sprint("n", r.IntN(5)); there && to != k {
						d.rename(k, to)
					}
				case 5:
					d.off()
					d.on(false)
				default:
					if o := ds[r.IntN(3)]; o != d {
						d.scan()
						o.scan()
						_, _ = talk(d, o, r.Int64N(20_000), r.Int64N(20_000))
					}
				}
			}
			settle(ds...)
			for _, d := range ds[1:] {
				if !maps.Equal(d.notes(), ds[0].notes()) {
					t.Fatalf("%v\n%v", ds[0].notes(), d.notes())
				}
			}
		})
	}
}
