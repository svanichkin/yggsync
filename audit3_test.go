package yggsync

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func ok(t *testing.T, errs ...error) {
	t.Helper()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

// Config.Dir may have any name: it is no pattern. What is cleared away is the
// collection's own, in this folder alone.
func TestDirNoPattern(t *testing.T) {
	for name, like := range map[string]string{"node[1]": "node1", "a*b": "axxb", "a?b": "axb", "open[": "open", "plain": "plain2"} {
		if filepath.Separator == '\\' && strings.ContainsAny(name, "*?") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			n, err := Open(Config{Dir: filepath.Join(root, name), Address: "201::1"})
			ok(t, err)
			defer n.Close()
			for _, does := range []struct {
				in []string
				do func() error
			}{
				{[]string{"base", "tmp"}, func() error { return n.Forget("docs") }},
				{[]string{"base"}, func() error { return n.Share("docs", newMemory(), Options{}) }},
			} {
				for _, in := range does.in {
					stay := []string{filepath.Join(root, like, in, short("docs")+"-1"), filepath.Join(root, name, in, short("other")+"-1")}
					mine := filepath.Join(root, name, in, short("docs")+"-1")
					for _, p := range append(stay, mine) {
						ok(t, os.MkdirAll(filepath.Dir(p), 0o700), os.WriteFile(p, nil, 0o600))
					}
				}
				ok(t, does.do())
				for _, in := range does.in {
					if _, err := os.Stat(filepath.Join(root, name, in, short("docs")+"-1")); !errors.Is(err, fs.ErrNotExist) {
						t.Error(in, ": there still: ", err)
					}
					_, err1 := os.Stat(filepath.Join(root, like, in, short("docs")+"-1"))
					_, err2 := os.Stat(filepath.Join(root, name, in, short("other")+"-1"))
					ok(t, err1, err2)
				}
			}
		})
	}
}

// What could not be cleared away is told of.
func TestNotCleared(t *testing.T) {
	d := newDevice(t, "A", Options{})
	var told []error
	d.Node.cfg.OnError = func(_, _ string, err error) { told = append(told, err) }
	stuck := filepath.Join(d.cfg.Dir, "base", short("new")+"-1")
	ok(t, os.MkdirAll(filepath.Join(stuck, "in it"), 0o700))
	if d.Forget("new") == nil {
		t.Fatal("not deleted, and nothing said")
	}
	ok(t, d.Share("new", newMemory(), Options{})) // nobody needs it: no reason not to share
	if len(told) != 1 {
		t.Fatal(told)
	}
	ok(t, d.Unshare("new"), os.RemoveAll(filepath.Join(d.cfg.Dir, "base")), d.Forget("c2"))
}

// TestFirstLookFails of an item that is there, and Open says it is not; or that
// goes at that moment.
func TestOpenSaysGone(t *testing.T) {
	gone := func(nth int) func(int) error {
		return func(i int) error {
			if i == nth {
				return fs.ErrNotExist
			}
			return nil
		}
	}
	for name, c := range map[string]struct {
		looks []func(int) error // of Stat, by look; Open always says so
		told  bool
		want  string
	}{
		"there":                  {[]func(int) error{nil}, true, "fresh"},
		"there each time":        {[]func(int) error{nil, nil}, true, "fresh"},
		"gone":                   {[]func(int) error{gone(2)}, false, "old"}, // made again since: new
		"there, then gone":       {[]func(int) error{nil, gone(2)}, true, "old"},
		"there, not to be asked": {[]func(int) error{func(i int) error { return map[bool]error{true: fs.ErrPermission}[i == 2] }}, true, "fresh"},
	} {
		t.Run(name, func(t *testing.T) {
			opts := Options{Conflict: Newest}
			a, b := newDevice(t, "A", opts), newDevice(t, "B", opts)
			b.put("doc", "fresh")
			a.skew = time.Hour
			a.src.writeLocked(Item{Key: "doc"}, []byte("old"))
			var told []error
			a.Node.cfg.OnError = func(_, _ string, err error) { told = append(told, err) }
			for _, stat := range c.looks {
				a.collection("c").src = asked{memory: a.src, n: new(int), stat: stat, open: fs.ErrNotExist}
				before := len(told)
				if err := a.Scan(t.Context(), "c"); (err != nil) != (len(told) > before) {
					t.Fatal(err, told)
				}
			}
			if (len(told) != 0) != c.told {
				t.Fatal(told)
			}
			a.collection("c").src = a.src
			a.scan()
			settle(t, []*device{a, b})
			want(t, a, map[string]string{"doc": c.want})
			want(t, b, map[string]string{"doc": c.want})
		})
	}
	// One known stays as it was.
	d := newDevice(t, "A", Options{})
	d.put("doc", "1")
	d.src.write("doc", "2", d.clock())
	d.collection("c").src = asked{memory: d.src, n: new(int), open: fs.ErrNotExist}
	if err := d.Scan(t.Context(), "c"); !errors.Is(err, fs.ErrNotExist) || len(d.Items("c")) != 1 {
		t.Fatal(err, d.Items("c"))
	}
}

// ending calls each of these at once while the source is used, and is that none
// returns before, and that all give the same.
func ending(t *testing.T, d *device, calls ...func() error) error {
	t.Helper()
	s := &slow{memory: d.src, at: "List", entered: make(chan struct{}), resume: make(chan struct{})}
	c := d.collection("c")
	c.src = s
	scan := make(chan error, 1)
	go func() { scan <- d.Scan(t.Context(), "c") }()
	<-s.entered
	got := make(chan error, len(calls))
	for _, call := range calls {
		go func() { got <- call() }()
	}
	eventually(t, "ending", func() bool { return c.uses.ended() })
	select {
	case err := <-got:
		t.Fatal("one did not wait: ", err)
	case <-time.After(50 * time.Millisecond):
	}
	if _, err := Open(d.cfg); !errors.Is(err, ErrInUse) {
		t.Fatal("the folder is free too early: ", err)
	}
	close(s.resume)
	<-scan
	all := []error{}
	for range calls {
		all = append(all, <-got)
	}
	for _, err := range all {
		if (err == nil) != (all[0] == nil) {
			t.Fatal(all)
		}
	}
	return all[0]
}

func TestClosedByMany(t *testing.T) {
	d := newDevice(t, "A", Options{})
	n := d.Node
	ok(t, ending(t, d, n.Close, n.Close, n.Close, n.Unsharer("c")))
	d.open() // the folder is free
	n = d.Node
	ok(t, ending(t, d, n.Unsharer("c"), n.Unsharer("c"), n.Unsharer("c")))
	ok(t, d.Share("c", d.src, d.opts))
	ok(t, n.Close(), n.Close())

	// What Close could not write each is told of.
	d.open()
	n = d.Node
	ok(t, n.Add(addr(5)))
	tmp := filepath.Join(d.cfg.Dir, "device.json.new")
	ok(t, os.MkdirAll(filepath.Join(tmp, "in the way"), 0o700))
	if n.Remove(addr(5)) == nil {
		t.Fatal("not in the way")
	}
	if ending(t, d, n.Close, n.Close) == nil || n.Close() == nil {
		t.Fatal("Close does not tell")
	}
	ok(t, os.RemoveAll(tmp))
	d.open()
	ok(t, d.Remove(addr(5)), d.Add(addr(6)))
	if n.Close() == nil { // as it was; and the folder is another's by now
		t.Fatal("the error is gone")
	}
	d.restart()
	if got := d.Devices(); !slices.Equal(got, []string{addr(6)}) {
		t.Fatal("written over: ", got)
	}
}

// Each ends its own sharing, however often it is called.
func TestUnsharer(t *testing.T) {
	d := newDevice(t, "A", Options{})
	if d.Unsharer("none")() == nil {
		t.Fatal("not shared, and ended")
	}
	first := d.Unsharer("c")
	ok(t, first(), d.Share("c", d.src, d.opts))
	ok(t, first(), d.Scan(t.Context(), "c"))
	second := d.Unsharer("c")
	ok(t, d.Unshare("c")) // by another
	if d.Unshare("c") == nil {
		t.Fatal("it is not shared by now")
	}
	ok(t, d.Share("c", d.src, d.opts), second(), first(), d.Scan(t.Context(), "c"))
	third := d.Unsharer("c")
	ok(t, d.Node.Close(), third())
}

// forgotten are the marks on the disk.
func forgotten(t *testing.T, d *device) []string {
	t.Helper()
	s, err := loadSelf(d.cfg.Dir)
	ok(t, err)
	return s.Forgotten
}

// An index that is gone gives nothing up: Forget does, and says so on the disk.
func TestIndexGone(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	left := func(want int) {
		t.Helper()
		ok(t, a.Trim())
		if got := len(events(t, a)); got != want {
			t.Fatalf("%d entries, not %d", got, want)
		}
	}
	again := func() { // and nothing is shared yet
		t.Helper()
		ok(t, a.Node.Close())
		n, err := Open(a.cfg)
		ok(t, err)
		n.now, a.Node = a.clock, n
	}
	a.put("one", "1")
	a.put("two", "2")
	a.skew = time.Hour
	ok(t, a.Unshare("c"), os.Remove(a.indexPath("c")))
	left(2)
	again()
	left(2)

	// Given up, but it cannot be written down: nothing is given up.
	tmp := filepath.Join(a.cfg.Dir, "device.json.new")
	block := func(on bool) {
		t.Helper()
		ok(t, os.RemoveAll(tmp))
		if on {
			ok(t, os.MkdirAll(filepath.Join(tmp, "in the way"), 0o700))
		}
	}
	ok(t, a.Share("c", a.src, a.opts), a.Unshare("c"))
	block(true)
	if a.Forget("c") == nil {
		t.Fatal("nothing said")
	}
	if _, err := os.Stat(a.indexPath("c")); err != nil {
		t.Fatal("the index went before the mark: ", err)
	}
	block(false)
	left(2)
	ok(t, a.Forget("never shared"))
	if got := forgotten(t, a); len(got) != 0 {
		t.Fatal(got)
	}
	ok(t, a.Forget("c"), a.Forget("c"))
	if got := forgotten(t, a); !slices.Equal(got, []string{"c"}) {
		t.Fatal(got)
	}

	// Shared again before it was trimmed, it is given up no more.
	block(true)
	if a.Share("c", a.src, a.opts) == nil {
		t.Fatal("shared, and given up on the disk")
	}
	block(false)
	ok(t, a.Share("c", a.src, a.opts))
	if got := forgotten(t, a); len(got) != 0 {
		t.Fatal(got)
	}
	a.scan()
	was := len(events(t, a))
	ok(t, a.Unshare("c"), os.Remove(a.indexPath("c")))
	a.skew = 2 * time.Hour
	left(was)

	// Given up, over an opening too; the mark goes with the last of it.
	ok(t, a.Forget("c"))
	again()
	left(1) // the last one always stays
	if got := forgotten(t, a); !slices.Equal(got, []string{"c"}) {
		t.Fatal(got)
	}
	ok(t, a.Share("other", newMemory(), Options{}))
	a.collection("other").src.(*memory).write("x", "1", a.clock())
	ok(t, a.Scan(t.Context(), "other"))
	left(1)
	again()
	left(1)
	if got := forgotten(t, a); len(got) != 0 {
		t.Fatal(got)
	}

	// Shared again, nothing is lost on either.
	ok(t, a.Share("c", a.src, a.opts))
	a.scan()
	settle(t, []*device{a, b})
	want(t, b, map[string]string{"one": "1", "two": "2"})
}

// The list of the devices is gone: that is not to have none.
func TestDevicesGone(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	a.put("one", "1")
	mustMeet(t, a, b)
	a.del("one")
	a.put("two", "2")
	a.skew = time.Hour
	was := len(events(t, a))
	var mu sync.Mutex
	var told []error
	a.cfg.OnError = func(_, _ string, err error) { mu.Lock(); told = append(told, err); mu.Unlock() }
	ok(t, a.Node.Close(), os.Remove(filepath.Join(a.cfg.Dir, "device.json")))
	for range 2 {
		a.open()
		if !slices.ContainsFunc(told, func(err error) bool { return errors.Is(err, errLost) }) {
			t.Fatal("not told: ", told)
		}
		told = nil
		ok(t, a.Trim())
		if got := len(events(t, a)); got != was {
			t.Fatalf("%d entries, not %d", got, was)
		}
		ok(t, a.Node.Close())
	}
	a.open()
	tmp := filepath.Join(a.cfg.Dir, "device.json.new")
	ok(t, os.MkdirAll(filepath.Join(tmp, "in the way"), 0o700))
	if a.SetDevices(b.Address()) == nil || !a.self.Lost || len(a.Devices()) != 0 {
		t.Fatal("set, and not saved")
	}
	ok(t, os.RemoveAll(tmp), a.Add(b.Address()), a.Trim())
	if got := len(events(t, a)); got != was { // are there more?
		t.Fatalf("%d entries, not %d", got, was)
	}
	ok(t, a.SetDevices(b.Address()), a.Trim())
	if got := len(events(t, a)); got != was-1 { // B has the first
		t.Fatalf("%d entries, not %d", got, was-1)
	}
	settle(t, []*device{a, b})
	want(t, b, map[string]string{"two": "2"})
	told = nil
	a.restart()
	if len(told) != 0 {
		t.Fatal(told)
	}
}
