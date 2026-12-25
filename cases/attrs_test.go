//go:build darwin || linux

package cases

import (
	"os"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/svanichkin/yggsync/folder"
)

const tag, note = "user.tag", "user.note"

func (d *device) setAttr(p, k, v string) {
	d.t.Helper()
	if err := unix.Setxattr(d.path(p), k, []byte(v), 0); err != nil {
		d.t.Skip("the disk keeps no attributes: ", err)
	}
}

func (d *device) attr(p, k string) string {
	b := make([]byte, 1000)
	n, err := unix.Getxattr(d.path(p), k, b)
	if err != nil {
		return "none"
	}
	return string(b[:n])
}

func wantAttr(t *testing.T, p, k, v string, ds ...*device) {
	t.Helper()
	settle(ds...)
	for _, d := range ds {
		if got := d.attr(p, k); got != v {
			t.Fatalf("%s: %s of %s is %q, not %q", d.name, k, p, got, v)
		}
	}
}

// An attribute set, changed and taken away, of a file and of a folder; it goes
// with the file to its new name.
func TestAttrs(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.write("d/x", "text")
	settle(a, b)
	for _, p := range []string{"d/x", "d"} {
		a.setAttr(p, tag, "red")
		wantAttr(t, p, tag, "red", a, b)
		b.setAttr(p, tag, "blue")
		wantAttr(t, p, tag, "blue", a, b)
		a.setAttr(p, note, "")
		wantAttr(t, p, note, "", a, b)
		must(t, unix.Removexattr(b.path(p), note))
		wantAttr(t, p, note, "none", a, b)
	}
	a.move("d/x", "d/y")
	wantAttr(t, "d/y", tag, "blue", a, b)
	b.move("d", "e")
	wantAttr(t, "e", tag, "blue", a, b)
	wantAttr(t, "e/y", tag, "blue", a, b)
	wantFiles(t, m{"e/": "", "e/y": "text"}, a, b)
}

// Of an attribute changed on both apart the later one stays; two different ones
// are both kept; and neither makes a conflict of the file.
func TestAttrsApart(t *testing.T) {
	t.Parallel()
	for _, r := range []folder.Conflict{folder.Newest, folder.Ask, folder.KeepBoth} {
		a, b := twoFolders(t, rule{conflict: r})
		a.write("x", "text")
		settle(a, b)
		a.setAttr("x", tag, "A")
		a.setAttr("x", note, "by a")
		a.scan()
		later()
		b.setAttr("x", tag, "B")
		wantAttr(t, "x", tag, "B", a, b)
		wantAttr(t, "x", note, "by a", a, b)
		wantFiles(t, m{"x": "text"}, a, b)
		a.setAttr("x", tag, "A")
		b.write("x", "changed")
		wantAttr(t, "x", tag, "A", a, b)
		wantFiles(t, m{"x": "changed"}, a, b)
		if a.waits()+b.waits() != 0 {
			t.Fatal("something waits")
		}
	}
}

func TestExecutable(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.write("run", "#!/bin/sh\n")
	settle(a, b)
	for _, mode := range []os.FileMode{0o755, 0o644, 0o755} {
		must(t, os.Chmod(a.path("run"), mode))
		settle(a, b)
		if got := get(os.Stat(b.path("run"))).Mode().Perm()&0o100 != 0; got != (mode&0o100 != 0) {
			t.Fatal(mode, got)
		}
	}
}

// What a link points to is not of the folder: it goes nowhere, and stays.
func TestLinks(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.write("x", "text")
	must(t, os.Symlink("x", a.path("link")))
	settle(a, b)
	if _, err := os.Lstat(b.path("link")); err == nil {
		t.Fatal("it came")
	}
	if _, err := os.Lstat(a.path("link")); err != nil {
		t.Fatal(err)
	}
}
