//go:build darwin || linux

package folder

import (
	"io/fs"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func (d *device) mode(p string) fs.FileMode {
	d.t.Helper()
	fi, err := os.Stat(d.path(p))
	must(d.t, err)
	return fi.Mode().Perm()
}

func (d *device) secret(p, data string) {
	d.t.Helper()
	must(d.t, os.WriteFile(d.path(p), []byte(data), 0o600))
	must(d.t, os.Chmod(d.path(p), 0o600))
}

func modes(t *testing.T, want fs.FileMode, p string, all ...*device) {
	t.Helper()
	for _, d := range all {
		if got := d.mode(p); got != want {
			t.Errorf("%s: %s is %v, not %v", d.name, p, got, want)
		}
	}
}

func skipOddUmask(t *testing.T, d *device) {
	d.write("plain", "1")
	if d.mode("plain") != 0o644 {
		t.Skip("another umask")
	}
}

func TestPrivate(t *testing.T) {
	all := devices(t, Options{}, "a", "b", "c")
	a, b, c := all[0], all[1], all[2]
	skipOddUmask(t, a)
	a.secret("key", "1")
	must(t, os.Mkdir(a.path("ssh"), 0o700))
	a.write("ssh/config", "1")
	a.scan()
	meet(t, a, b)
	meet(t, b, c)
	modes(t, 0o600, "key", a, b, c)
	modes(t, 0o700, "ssh", a, b, c)
	modes(t, 0o644, "plain", a, b, c)
	// Changed elsewhere, renamed, begun again: it stays so.
	c.write("key", "22")
	must(t, os.Rename(c.path("key"), c.path("key2")))
	meet(t, c, b)
	b = b.again(Options{})
	meet(t, b, a)
	modes(t, 0o600, "key2", a, b, c)
	// Closed later.
	must(t, os.Chmod(a.path("plain"), 0o600))
	meet(t, a, b)
	meet(t, b, c)
	modes(t, 0o600, "plain", a, b, c)
	// Opened on one: the others leave theirs closed, and all is quiet.
	must(t, os.Chmod(a.path("plain"), 0o644))
	for range 3 {
		meet(t, a, b)
		meet(t, b, c)
		meet(t, a, c)
	}
	modes(t, 0o644, "plain", a)
	modes(t, 0o600, "plain", b, c)
	history := func() (n int) {
		for range a.n.History() {
			n++
		}
		return n
	}
	was := history()
	meet(t, a, b)
	meet(t, a, c)
	if now := history(); now != was {
		t.Errorf("%d changes with nothing done", now-was)
	}
}

// From the start: the file is never there open, though its attributes come after it.
func TestPrivateAtOnce(t *testing.T) {
	a, b := two(t, Options{})
	skipOddUmask(t, a)
	a.secret("key", "1")
	must(t, os.Mkdir(a.path("ssh"), 0o700))
	a.write("ssh/config", "1")
	a.scan()
	r, err := b.open()
	must(t, err)
	defer r.Close()
	for _, k := range []string{"key", "ssh/config"} {
		it, err := (content{a.Folder}).Stat(k)
		must(t, err)
		if !it.Private {
			t.Fatal(k, "is not told to be closed")
		}
		_, err = (content{b.Folder}).Put(it, strings.NewReader("1"), "")
		must(t, err)
		modes(t, 0o600, k, b)
	}
	// With no attributes after it, it is no change of b's.
	b.mu.Lock()
	defer b.mu.Unlock()
	fi, err := r.Lstat("key")
	must(t, err)
	if got, err := b.attrsOf(r, "key", fi); got != nil || err != nil {
		t.Fatalf("%s %v", got, err)
	}
}

func TestPrivateCopies(t *testing.T) {
	for _, rule := range []Conflict{KeepBoth, Ask} {
		a, b := two(t, Options{Conflict: rule})
		skipOddUmask(t, a)
		a.secret("key", "1")
		meet(t, a, b)
		a.secret("key", "2")
		a.scan()
		time.Sleep(20 * time.Millisecond)
		b.secret("key", "33")
		meet(t, a, b)
		meet(t, a, b)
		if rule == Ask {
			w, err := a.Conflicts()
			must(t, err)
			if len(w) != 1 {
				t.Fatal(w)
			}
			must(t, a.Resolve(ctx, w[0], Both))
		}
		meet(t, a, b)
		meet(t, a, b)
		names := 0
		for k := range a.all() {
			if strings.HasPrefix(k, "key") {
				modes(t, 0o600, k, a, b)
				names++
			}
		}
		if names != 2 {
			t.Fatal(a.all())
		}
	}
}

func TestPrivateRestored(t *testing.T) {
	a, b := two(t, Options{})
	skipOddUmask(t, a)
	a.secret("key", "1")
	meet(t, a, b)
	must(t, os.Remove(a.path("key")))
	meet(t, a, b)
	old, err := b.Old()
	must(t, err)
	must(t, b.Restore(ctx, old[len(old)-1]))
	modes(t, 0o600, "key", b)
	meet(t, a, b)
	modes(t, 0o600, "key", a, b)
}

// Where the user has all new files closed, those of the others are closed too, and
// that is no news to the others.
func TestStrictUmask(t *testing.T) {
	a, b := two(t, Options{})
	must(t, os.Mkdir(a.path("d"), 0o755))
	must(t, os.WriteFile(a.path("d/f"), []byte("1"), 0o644))
	must(t, os.Chmod(a.path("d"), 0o755))
	must(t, os.Chmod(a.path("d/f"), 0o644))
	defer syscall.Umask(syscall.Umask(0o077))
	for range 3 {
		meet(t, a, b)
	}
	modes(t, 0o600, "d/f", b)
	modes(t, 0o700, "d", b)
	must(t, os.WriteFile(b.path("d/f"), []byte("22"), 0o600))
	b = b.again(Options{})
	for range 3 {
		meet(t, a, b)
	}
	modes(t, 0o644, "d/f", a)
	modes(t, 0o755, "d", a)
	b.secret("own", "1")
	meet(t, a, b)
	modes(t, 0o600, "own", a)
}
