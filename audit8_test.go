package yggsync

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Of a device.json that is not whole nobody knows whom the history waits for: it is
// not trimmed until the app says. A list of no devices is one all the same.
func TestDevicesNotWhole(t *testing.T) {
	for what, c := range map[string]struct {
		change func(all map[string]any)
		lost   bool
	}{
		"nothing in it": {func(all map[string]any) { clear(all) }, true},
		"no list":       {func(all map[string]any) { delete(all, "devices") }, true},
		"null":          {func(all map[string]any) { all["devices"] = nil }, true},
		"no address":    {func(all map[string]any) { delete(all, "address") }, true},
		"whole":         {func(map[string]any) {}, false},
	} {
		t.Run(what, func(t *testing.T) {
			a := newDevice(t, "A", Options{})
			a.put("doc", "1")
			a.del("doc")
			a.skew = 60 * 24 * time.Hour
			ok(t, a.Close())
			file := filepath.Join(a.cfg.Dir, "device.json")
			b, err := os.ReadFile(file)
			ok(t, err)
			all := map[string]any{}
			ok(t, json.Unmarshal(b, &all))
			if all["devices"] == nil {
				t.Fatal("of no devices, and it does not say so: ", string(b))
			}
			c.change(all)
			b, err = json.Marshal(all)
			ok(t, err, os.WriteFile(file, b, 0o600))
			for range 2 { // it is known after another start too
				a.open()
				ok(t, a.Trim())
				if left := a.journal.n != 0 && len(a.collection("c").idx.entries) != 0; left != c.lost {
					t.Fatal("the history is there: ", left)
				}
				ok(t, a.Close())
			}
			a.open()
			ok(t, a.SetDevices(), a.Trim())
			if n := len(a.collection("c").idx.entries); n != 0 {
				t.Fatal("it waits still")
			}
		})
	}
}

// A node closed does nothing to its folder, and Close waits for a Trim that goes on.
func TestTrimAndClose(t *testing.T) {
	a := newDevice(t, "A", Options{})
	a.put("x", "1")
	c := a.collection("c")
	c.mu.Lock() // Trim is to wait for it
	part, long := filepath.Join(a.Dir(), "tmp", "part"), time.Now().Add(-partLife-time.Hour)
	ok(t, os.WriteFile(part, nil, 0o600), os.Chtimes(part, long, long))
	trimmed, closed := make(chan error, 1), make(chan error, 1)
	go func() { trimmed <- a.Trim() }()
	n := a.Node
	eventually(t, "a Trim that goes on", func() bool { _, err := os.Stat(part); return err != nil })
	go func() { closed <- n.Close() }()
	eventually(t, "closing", func() bool { n.mu.Lock(); defer n.mu.Unlock(); return n.closed })
	select {
	case <-closed:
		t.Error("Close did not wait")
	case <-time.After(50 * time.Millisecond):
	}
	c.unlock()
	ok(t, <-trimmed, <-closed)
	b := newDevice(t, "B", Options{})
	b.inDir.Add(1) // one that is at the files, with no lock held
	go func() { closed <- b.Close() }()
	select {
	case <-closed:
		t.Error("Close did not wait")
	case <-time.After(50 * time.Millisecond):
	}
	b.inDir.Done()
	ok(t, <-closed)
	ok(t, os.WriteFile(part, nil, 0o600), os.Chtimes(part, long, long)) // another's by now
	if err := n.Trim(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if _, err := os.Stat(part); err != nil {
		t.Fatal(err)
	}
}

// The index written anew says still that the source was looked through: what is made
// after it is of a known time.
func TestLookedWrittenAnew(t *testing.T) {
	a := newDevice(t, "A", Options{})
	a.put("x", "1")
	c := a.collection("c")
	c.mu.Lock()
	writer := c.idx.writer
	err := c.idx.rewrite()
	c.unlock()
	ok(t, err)
	a.restart()
	if x := a.collection("c").idx; !x.looked || x.writer != writer {
		t.Fatal(x.looked, x.writer, writer)
	}
}
