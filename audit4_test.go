package yggsync

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// The key that signed the history is gone: Open says so, and changes nothing.
func TestKeyGone(t *testing.T) {
	tree := func(dir string) string {
		var out []string
		ok(t, filepath.Walk(dir, func(p string, fi os.FileInfo, err error) error {
			if err == nil && !fi.IsDir() {
				b, err := os.ReadFile(p)
				out = append(out, p+string(b))
				return err
			}
			return err
		}))
		return strings.Join(out, "\n")
	}
	for name, lose := range map[string]func(dir string) error{
		"device.json": func(dir string) error { return os.Remove(filepath.Join(dir, "device.json")) },
		"its key":     func(dir string) error { return os.WriteFile(filepath.Join(dir, "device.json"), []byte(`{}`), 0o600) },
		"the journal too": func(dir string) error {
			return errors.Join(os.Remove(filepath.Join(dir, "device.json")), os.Remove(filepath.Join(dir, "journal.jsonl")))
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := ownKey(t, "A", Options{})
			a.put("doc", "1")
			ok(t, a.Node.Close())
			keep := filepath.Join(t.TempDir(), "copy")
			ok(t, os.CopyFS(keep, os.DirFS(a.cfg.Dir)))
			ok(t, lose(a.cfg.Dir))
			was := tree(a.cfg.Dir)
			for range 2 {
				if _, err := Open(a.cfg); !errors.Is(err, ErrKeyLost) {
					t.Fatal(err)
				}
			}
			if tree(a.cfg.Dir) != was {
				t.Fatal("something was changed")
			}
			// Put back, all is as it was.
			for _, f := range []string{"device.json", "journal.jsonl"} {
				b, err := os.ReadFile(filepath.Join(keep, f))
				ok(t, err, os.WriteFile(filepath.Join(a.cfg.Dir, f), b, 0o600))
			}
			a.open()
			a.scan()
			ok(t, a.Verify(t.Context()))
			if len(events(t, a)) != 1 {
				t.Fatal("the history is gone")
			}
			// Or it is another device, in a new folder.
			ok(t, a.Node.Close())
			a.cfg.Dir = t.TempDir()
			a.open()
			a.scan()
			ok(t, a.Verify(t.Context()))
		})
	}
}

func TestSetDevices(t *testing.T) {
	a := newDevice(t, "A", Options{})
	is := func(want ...string) {
		t.Helper()
		slices.Sort(want)
		if got := a.Devices(); !slices.Equal(got, want) {
			t.Fatal(got, want)
		}
	}
	ok(t, a.SetDevices(addr(2), addr(3), addr(3)))
	is(addr(2), addr(3))
	for _, bad := range []string{"no address", a.Address()} {
		if a.SetDevices(addr(4), bad) == nil {
			t.Fatal(bad)
		}
	}
	is(addr(2), addr(3))
	tmp := filepath.Join(a.cfg.Dir, "device.json.new")
	ok(t, os.MkdirAll(filepath.Join(tmp, "in the way"), 0o700))
	if a.SetDevices(addr(3), addr(4)) == nil {
		t.Fatal("not saved")
	}
	is(addr(3)) // one left out is a stranger all the same
	if a.SetDevices(addr(3)) == nil {
		t.Fatal("it is not on the disk yet")
	}
	ok(t, os.RemoveAll(tmp), a.SetDevices(addr(3)))
	a.restart()
	is(addr(3))
	ok(t, a.SetDevices())
	a.restart()
	is()
	ok(t, a.Node.Close())
	if err := a.SetDevices(addr(2)); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// One left out is cut off, one that stays is not.
func TestSetDevicesInTouch(t *testing.T) {
	w := newWeb()
	a, b, c := w.device(t, 1), w.device(t, 2), w.device(t, 3)
	together(a, b, c)
	for _, d := range []*device{a, b, c} {
		go func() { _ = d.Serve(t.Context()) }()
	}
	in := func(d *device) bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return slices.ContainsFunc(a.of(d.Address()), func(s *Session) bool { return !s.closed.Load() })
	}
	eventually(t, "in touch", func() bool { return in(b) && in(c) })
	ok(t, a.SetDevices(b.Address()))
	eventually(t, "cut off", func() bool { return !in(c) })
	time.Sleep(20 * time.Millisecond)
	if !in(b) || in(c) {
		t.Fatal(in(b), in(c))
	}
}

// The list lost and given one by one: no deletion is forgotten before those
// still to be added have it.
func TestDevicesOneByOne(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	together(a, b, c)
	a.put("doc", "1")
	settle(t, []*device{a, b, c})
	a.del("doc")
	a.put("next", "2")
	settle(t, []*device{a, b})
	a.skew = time.Hour
	ok(t, a.Node.Close(), os.Remove(filepath.Join(a.cfg.Dir, "device.json")))
	a.open()
	ok(t, a.Add(b.Address()), a.Trim())
	a.restart() // it is lost still
	ok(t, a.Trim(), a.Add(c.Address()), a.Trim(), a.SetDevices(b.Address(), c.Address()), a.Trim())
	settle(t, []*device{a, c})
	want(t, c, map[string]string{"next": "2"})
	settle(t, []*device{a, b, c})
	ok(t, a.Trim())
	if a.collection("c").idx.entries["doc"] != nil {
		t.Fatal("kept for nobody")
	}
}
