package cases

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/folder"
	"github.com/svanichkin/yggsync/internal/disk"
)

// live has the devices watch their folders and talk all the time, as programs
// that run do, until the end of f.
func live(t *testing.T, ds []*device, f func()) {
	t.Helper()
	c, stop := context.WithCancel(ctx)
	var all sync.WaitGroup
	for i, a := range ds {
		all.Go(func() { _ = a.f.Watch(c) })
		for _, b := range ds[i+1:] {
			all.Go(func() {
				for c.Err() == nil {
					_, _ = talk(a, b, whole, whole)
					time.Sleep(5 * time.Millisecond)
				}
			})
		}
	}
	defer all.Wait()
	defer stop()
	f()
}

// The second program that is to share a folder is told that it is in use, and
// takes it when the first has ended.
func TestFolderInUse(t *testing.T) {
	t.Parallel()
	a := newDevice(t, "a", files, rule{})
	b := &device{t: t, kind: files, name: "b", core: t.TempDir(), dir: a.dir, errs: &problems{}}
	b.n = nodeTelling(t, b, b.errs)
	if err := b.share(false); !errors.Is(err, yggsync.ErrInUse) {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if os.Symlink(a.dir, link) == nil { // by another path
		b.dir = link
		if err := b.share(false); !errors.Is(err, yggsync.ErrInUse) {
			t.Fatal(err)
		}
	}
	a.off()
	must(t, b.share(false), b.f.Close())
}

// unlocked is for two programs that do not see each other's locks. No other
// test runs meanwhile: the caller is not Parallel.
func unlocked(t *testing.T) {
	was := disk.LockUser
	disk.LockUser = func(string) (io.Closer, error) { return io.NopCloser(nil), nil }
	t.Cleanup(func() { disk.LockUser = was })
}

// Two that do not see one another's lock (of two users, of two computers with
// a network disk), each a device, with one and the same folder, and a third with
// its own: nothing goes round, nothing is doubled.
func TestOneFolderTwice(t *testing.T) {
	unlocked(t)
	for _, r := range []rule{{}, {conflict: folder.KeepBoth}} {
		a, c := twoFolders(t, r)
		b := &device{t: t, kind: files, name: "c", core: t.TempDir(), dir: a.dir, rule: r, errs: &problems{}}
		b.on(false)
		t.Cleanup(b.off)
		know(t, a, b, c)
		a.write("d/x", "text")
		a.write("y", "text")
		wantFiles(t, m{"d/": "", "d/x": "text", "y": "text"}, a, b, c)
		a.move("d/x", "d/z")
		wantFiles(t, m{"d/": "", "d/z": "text", "y": "text"}, a, b, c)
		a.move("d", "e")
		wantFiles(t, m{"e/": "", "e/z": "text", "y": "text"}, a, b, c)
		// Seen by one of the two alone, or by the third.
		for i, by := range []*device{a, b, c, c, b, a} {
			from, to := "y"+strings.Repeat("y", i), "y"+strings.Repeat("y", i+1)
			by.move(from, to)
			by.scan()
			if _, err := talk(by, []*device{b, c, a}[i%3], whole, whole); err != nil && by != []*device{b, c, a}[i%3] {
				t.Fatal(err)
			}
			wantFiles(t, m{"e/": "", "e/z": "text", to: "text"}, a, b, c)
		}
		c.write("e/z", "changed by c")
		wantFiles(t, m{"e/": "", "e/z": "changed by c", "yyyyyyy": "text"}, a, b, c)
		a.write("e/z", "changed in the two")
		wantFiles(t, m{"e/": "", "e/z": "changed in the two", "yyyyyyy": "text"}, a, b, c)
		must(t, os.Remove(a.path("yyyyyyy")))
		wantFiles(t, m{"e/": "", "e/z": "changed in the two"}, a, b, c)
	}
}

// The same, all three watching their folders and talking all the time: what is
// renamed comes to rest, and nothing of what was in the files is lost. (The old
// name may come back: one of the two took it for a file made anew.)
func TestOneFolderTwiceLive(t *testing.T) {
	unlocked(t)
	a, c := newDevice(t, "a", files, rule{}), newDevice(t, "b", files, rule{})
	b := &device{t: t, kind: files, name: "c", core: t.TempDir(), dir: a.dir, errs: &problems{}}
	ds := []*device{a, b, c}
	for _, d := range ds {
		if d != b {
			d.off()
		}
		d.more = func(o *folder.Options) { o.Every = 10 * time.Millisecond }
		d.on(false)
	}
	t.Cleanup(b.off)
	know(t, ds...)
	live(t, ds, func() {
		for i := range 12 {
			by, other := a, c
			if i%2 == 1 {
				by, other = c, a
			}
			name := fmt.Sprint("d/", i)
			by.write(name, "text "+name)
			there := func(p string) func() bool {
				return func() bool { _, err := os.Stat(other.path(p)); return err == nil }
			}
			soon(t, name+" came", there(name))
			by.move(name, name+" renamed")
			soon(t, name+" came renamed", there(name+" renamed"))
		}
		// At rest, nothing is written any more.
		soon(t, "rest", func() bool {
			n := entries(ds)
			time.Sleep(500 * time.Millisecond)
			return entries(ds) == n
		})
	})
	settle(ds...)
	for _, d := range ds {
		got := d.files()
		for i := range 12 {
			name := fmt.Sprint("d/", i)
			if got[name+" renamed"] != "text "+name {
				t.Fatal(d.name, got)
			}
		}
		if len(got) > 25 {
			t.Fatal("copies are made: ", got)
		}
	}
}

func soon(t *testing.T, what string, is func() bool) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); !is(); time.Sleep(3 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("not yet: ", what)
		}
	}
}
