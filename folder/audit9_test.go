package folder

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/solve"
	"github.com/svanichkin/yggsync/sourcetest"
)

// halfway leaves the file as a replacement does that was broken off between its two
// renames, on a disk with no links.
func (d *device) halfway(p string) {
	d.t.Helper()
	old := oldDir + "/2026-12-25 10-00-00 replaced/" + p
	must(d.t, os.MkdirAll(filepath.Dir(d.path(old)), 0o700))
	must(d.t, os.MkdirAll(d.path(tmpDir), 0o700))
	must(d.t, os.Rename(d.path(p), d.path(old)))
	d.write(tmpDir+"/swap-"+filepath.Base(p), p+"\x00"+old)
}

func (d *device) away(yes bool) {
	d.t.Helper()
	from, to := d.dir, d.dir+"-away"
	if !yes {
		from, to = to, from
	}
	must(d.t, os.Rename(from, to))
}

func (d *device) swapping() (n int) {
	es, _ := os.ReadDir(d.path(tmpDir))
	for _, e := range es {
		if strings.HasPrefix(e.Name(), "swap-") {
			n++
		}
	}
	return n
}

// The disk was gone in the middle of a replacement: when it is back the file is in its
// place, and is not one deleted, on any device. What was deleted since stays so.
func TestHalfReplaced(t *testing.T) {
	t.Parallel()
	for name, back := range map[string]func(b *device) *device{
		"at the start": func(b *device) *device { return b.again(Options{}) },
		"away at the start": func(b *device) *device {
			must(b.t, b.Close())
			must(b.t, b.n.Close())
			b.away(true)
			b = open(b.t, b.name, b.core, b.dir, Options{})
			b.away(false)
			return b
		},
		"gone, and seen": func(b *device) *device {
			b.away(true)
			fails(b.t, b.Scan(ctx), yggsync.ErrAway)
			b.away(false)
			return b
		},
		"gone, and not seen": func(b *device) *device { return b },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, b := two(t, Options{})
			for _, p := range []string{"f", "d/f", "e/g"} {
				a.write(p, p)
			}
			meet(t, a, b)
			b.halfway("f")
			b.halfway("e/g")
			must(t, os.RemoveAll(b.path("e"))) // by the user
			b.write(tmpDir+"/swap-cut", "d/")
			b = back(b)
			meet(t, a, b)
			same(t, map[string]string{"f": "f", "d/": "", "d/f": "d/f"}, a, b)
			if b.swapping() != 0 {
				t.Fatal("the notes are there still")
			}
		})
	}
}

var errDisk = errors.New("the disk is gone")

// noLinks has the package work as on a disk with no links. Not in parallel.
func noLinks(t *testing.T) {
	t.Cleanup(func() { link, rename = (*os.Root).Link, (*os.Root).Rename })
	link = func(*os.Root, string, string) error { return errors.ErrUnsupported }
}

// A replacement there that fails, at any of its steps, loses nothing.
func TestReplacedWithNoLinks(t *testing.T) {
	noLinks(t)
	for _, failed := range [][2]int32{{}, {1, 1}, {2, 2}, {2, 3}, {2, 1000}} { // the first and the last of the renames
		t.Run(fmt.Sprint(failed), func(t *testing.T) {
			a, b := two(t, Options{})
			a.write("f", "1")
			meet(t, a, b)
			later()
			a.write("f", "2")
			a.scan()
			var n atomic.Int32
			rename = func(r *os.Root, from, to string) error {
				if i := n.Add(1); i >= failed[0] && i <= failed[1] {
					return errDisk
				}
				return r.Rename(from, to)
			}
			err := talk(a, b, 1<<40)
			if (err != nil) != (failed[0] > 0) {
				t.Fatal(err)
			}
			err = b.Scan(ctx)
			if failed[1] == 1000 {
				fails(t, err, errDisk) // it cannot be put back: nothing is said of the file
				if it, ok := b.n.Item("docs", "f"); !ok {
					t.Fatal(it, "taken for deleted")
				}
				n.Store(1000)
				err = b.Scan(ctx)
			}
			must(t, err)
			for range 2 {
				sourcetest.Exchange(t, a.n, b.n)
			}
			same(t, map[string]string{"f": "2"}, a, b)
			if b.swapping() != 0 {
				t.Fatal("the note is there still")
			}
			old := must2(b.Old())
			if len(old) != 1 || must2(os.ReadFile(old[0].File))[0] != '1' {
				t.Fatal(old)
			}
		})
	}
}

// Until both renames are on the disk the note stays, and is of use to the next start
// alone: a file deleted meanwhile is one deleted.
func TestNoteStaysUntilOnDisk(t *testing.T) {
	noLinks(t)
	a := devices(t, Options{}, "a")[0]
	a.write("f", "1")
	a.write("g", "1")
	a.scan()
	later()
	for _, p := range []string{"f", "g"} {
		it := must2((content{a.Folder}).Stat(p))
		must2((content{a.Folder}).Put(yggsync.Item{Key: p, Size: 1, Modified: 5}, strings.NewReader("2"), it.Stamp))
	}
	if a.swapping() != 2 {
		t.Fatal("no notes: ", a.swapping())
	}
	must(t, os.Remove(a.path("g")))
	must(t, a.finish(must2(a.open())))
	a.whole.Store(false)
	must(t, a.finish(must2(a.open())))
	if a.read("f") != "2" || !strings.HasPrefix(a.read("g"), "!") || a.swapping() != 2 {
		t.Fatal(a.all(), a.swapping())
	}
	a.scan() // it is flushed
	same(t, map[string]string{"f": "2"}, a)
	if a.swapping() != 0 {
		t.Fatal("the notes are there still")
	}
	// The disk was gone before it had the second of the two.
	later()
	it := must2((content{a.Folder}).Stat("f"))
	must2((content{a.Folder}).Put(yggsync.Item{Key: "f", Size: 1, Modified: 6}, strings.NewReader("3"), it.Stamp))
	must(t, os.Remove(a.path("f")))
	a.away(true)
	fails(t, a.Scan(ctx), yggsync.ErrAway)
	a.away(false)
	a.scan()
	same(t, map[string]string{"f": "2"}, a)
}

// An answer is not taken with a context that has ended. What was put in its place as the
// folder was closed is no error: the next Share tells of it.
func TestAnswerAndEnd(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b, "f.bin")
	c := waiting(t, a)[0]
	over, stop := context.WithCancel(ctx)
	stop()
	for _, x := range []Answer{Later, Earlier, Both} {
		fails(t, a.Resolve(over, c, x), context.Canceled)
	}
	if len(waiting(t, a)) != 1 || len(a.all()) != 1 {
		t.Fatal(a.all())
	}
	a.stop()
	must(t, a.bring(ctx, c.key, "g.bin", c.At, nil))
	a = a.again(Options{Conflict: Ask})
	meet(t, a, b)
	same(t, map[string]string{"f.bin": "later", "g.bin": "earlier"}, a, b)
}

// What waited on a disk that was not there at the start is given to the Resolver when
// it is.
func TestResolverWhenBack(t *testing.T) {
	first := solve.First
	t.Cleanup(func() { solve.First = first })
	solve.First = time.Hour // not by itself
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b, "f.bin")
	if len(waiting(t, a)) != 1 {
		t.Fatal("nothing waits")
	}
	must(t, a.Close())
	must(t, a.n.Close())
	a.away(true)
	a = open(t, "a", a.core, a.dir, Options{Resolver: func(_ context.Context, _, earlier string) (string, error) { return earlier, nil }})
	until(t, a.unsolved.Unseen)
	a.away(false)
	a.scan()
	until(t, func() bool {
		_ = talk(a, b, 1<<40)
		return a.read("f.bin") == "earlier" && b.read("f.bin") == "earlier" && len(waiting(t, b)) == 0
	})
}

// An error of the Resolver's own is the end of it: it is not asked again and again.
func TestResolverNotAskedAgain(t *testing.T) {
	first := solve.First
	t.Cleanup(func() { solve.First = first })
	solve.First = time.Millisecond
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b, "f.bin")
	must(t, a.Close())
	for what, answer := range map[string]func(now string) (string, error){
		"an error": func(string) (string, error) { return "", errDisk },
		"no file":  func(now string) (string, error) { return now + "-none", nil },
		"a folder": func(now string) (string, error) { return filepath.Dir(now), nil },
	} {
		var asked atomic.Int32
		f, err := Share(a.n, "docs", a.dir, Options{Resolver: func(_ context.Context, now, _ string) (string, error) { asked.Add(1); return answer(now) }})
		must(t, err)
		until(t, func() bool { return asked.Load() > 0 })
		time.Sleep(50 * time.Millisecond)
		must(t, f.Close())
		if n := asked.Load(); n != 1 {
			t.Fatal(what, ": asked ", n)
		}
	}
	// But what the folder did not let be done is tried again.
	noLinks(t)
	var bad atomic.Bool
	bad.Store(true)
	rename = func(r *os.Root, from, to string) error {
		if bad.Load() {
			return errDisk
		}
		return r.Rename(from, to)
	}
	var asked atomic.Int32
	f, err := Share(a.n, "docs", a.dir, Options{Resolver: func(_ context.Context, _, earlier string) (string, error) { asked.Add(1); return earlier, nil }})
	must(t, err)
	until(t, func() bool { return asked.Load() > 1 })
	if a.read("f.bin") != "later" {
		t.Fatal(a.all())
	}
	bad.Store(false)
	until(t, func() bool { return a.read("f.bin") == "earlier" })
	must(t, f.Close())
}

// Two that waited of one second are both kept; the same one is not kept twice.
func TestBothOfOneSecond(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{Conflict: Ask})
	at := time.Date(2026, 12, 25, 14, 30, 5, 0, time.UTC).UnixMilli()
	a.write("d/x.txt", "now")
	for i, v := range []string{"one", "two", "one", "three"} {
		p := a.copyKey(yggsync.Item{Key: "d/x.txt", Modified: at + int64(i)}, yggsync.Item{Key: "d/x.txt", Modified: at + 5000})
		a.write(p, v)
	}
	a.scan()
	for _, c := range waiting(t, a) {
		must(t, a.Resolve(ctx, c, Both))
	}
	meet(t, a, b)
	same(t, map[string]string{"d/": "", "d/x.txt": "now", "d/x (conflict 2026-12-25 14-30-05).txt": "one",
		"d/x (conflict 2026-12-25 14-30-05 2).txt": "two", "d/x (conflict 2026-12-25 14-30-05 3).txt": "three"}, a, b)
	if len(waiting(t, a))+len(waiting(t, b)) != 0 {
		t.Fatal("it waits still")
	}
}

// With a context that has ended nothing is changed; one that ends, and Close, break off
// the copying of a long file.
func TestRestoreBrokenOff(t *testing.T) {
	if testing.Short() || runtime.GOOS == "windows" {
		t.Skip("a long file")
	}
	t.Cleanup(func() { cloned = clone })
	cloned = func(*os.Root, *os.File, string) error { return errors.ErrUnsupported }
	a, b := two(t, Options{})
	a.write("f", "one")
	meet(t, a, b)
	later()
	b.write("f", "two")
	meet(t, a, b)
	old := must2(a.Old())[0]
	const long = 16 << 30 // with nothing in it on the disk
	if a.room(long) != nil {
		t.Skip("no room")
	}
	must(t, os.Truncate(old.File, long))
	had := a.all()
	nothing := func(err, with error) {
		t.Helper()
		fails(t, err, with)
		if now := a.all(); !maps.Equal(now, had) {
			t.Fatal(now)
		}
		es, _ := os.ReadDir(a.path(tmpDir))
		for _, e := range es {
			if strings.HasPrefix(e.Name(), "put-") {
				t.Fatal("left: ", e.Name())
			}
		}
	}
	c, stop := context.WithCancel(ctx)
	stop()
	nothing(a.Restore(c, old), context.Canceled)
	copying := func() bool {
		es, _ := os.ReadDir(a.path(tmpDir))
		return slices.ContainsFunc(es, func(e fs.DirEntry) bool {
			fi, err := e.Info()
			return err == nil && strings.HasPrefix(e.Name(), "put-") && fi.Size() > 0
		})
	}
	for _, end := range []struct {
		by   func(stop func()) error
		with error
	}{
		{func(stop func()) error { stop(); return nil }, context.Canceled},
		{func(func()) error { return a.Close() }, ErrClosed},
	} {
		c, stop := context.WithCancel(ctx)
		got := make(chan error, 1)
		go func() { got <- a.Restore(c, old) }()
		until(t, copying)
		start := time.Now()
		must(t, end.by(stop))
		nothing(<-got, end.with)
		if took := time.Since(start); took > 5*time.Second {
			t.Fatal("copied to the end: ", took)
		}
		stop()
	}
}
