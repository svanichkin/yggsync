package cases

import (
	"os"
	"path"
	"testing"

	"github.com/svanichkin/yggsync/folder"
)

// Renamed on the one, then on the other, and so on.
func TestRenamedByTurns(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		a.put("0", "text")
		want(t, m{"0": "text"}, a, b)
		for i, to := range []string{"1", "2", "3", "0"} {
			from := []string{"0", "1", "2", "3"}[i]
			[]*device{a, b}[i%2].rename(from, to)
			want(t, m{to: "text"}, a, b)
		}
	})
}

// Renamed on both apart, to two names: both are there, and the old one is not.
func TestRenamedApart(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		a.put("x", "text")
		settle(a, b)
		a.rename("x", "by a")
		later()
		b.rename("x", "by b")
		want(t, m{"by a": "text", "by b": "text"}, a, b)
	})
}

func TestRenamedAlike(t *testing.T) {
	pairs(t, rule{conflict: folder.KeepBoth}, func(t *testing.T, a, b *device) {
		a.put("x", "text")
		settle(a, b)
		a.rename("x", "y")
		later()
		b.rename("x", "y")
		want(t, m{"y": "text"}, a, b)
	})
}

// Renamed here and changed there: the change is not lost, it is under the name
// it was made at.
func TestRenamedAndChanged(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		a.put("x", "old")
		settle(a, b)
		a.rename("x", "y")
		later()
		b.put("x", "new")
		want(t, m{"y": "old", "x": "new"}, a, b)
	})
}

func TestRenamedOver(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		a.put("x", "x")
		a.put("y", "y")
		settle(a, b)
		a.rename("x", "y")
		want(t, m{"y": "x"}, a, b)
	})
}

// Two names changed for one another.
func TestNamesSwapped(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		a.put("x", "x")
		a.put("y", "y")
		settle(a, b)
		a.rename("x", "z")
		a.rename("y", "x")
		a.rename("z", "y")
		want(t, m{"y": "x", "x": "y"}, a, b)
	})
}

func twoFolders(t *testing.T, r rule) (a, b *device) {
	t.Helper()
	a, b = newDevice(t, "a", files, r), newDevice(t, "b", files, r)
	know(t, a, b)
	return a, b
}

func wantFiles(t *testing.T, files m, ds ...*device) {
	t.Helper()
	settle(ds...)
	for _, d := range ds {
		got := d.files()
		if len(got) != len(files) {
			t.Fatalf("%s has %v, not %v", d.name, got, files)
		}
		for k, v := range files {
			if g, ok := got[k]; !ok || g != v {
				t.Fatalf("%s has %v, not %v", d.name, got, files)
			}
		}
	}
}

func (d *device) move(from, to string) {
	d.t.Helper()
	must(d.t, os.MkdirAll(path.Dir(d.path(to)), 0o777), os.Rename(d.path(from), d.path(to)))
}

func TestLargeRenamed(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	film := random(5 << 20)
	a.write("film.mov", film)
	settle(a, b)
	a.move("film.mov", "2026/Film.mov")
	if went := meet(a, b); went > 100<<10 {
		t.Fatalf("%d bytes went", went)
	}
	wantFiles(t, m{"2026/": "", "2026/Film.mov": film}, a, b)
}

func TestCaseOfName(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.write("dir/photo.jpg", "x")
	settle(a, b)
	a.move("dir/photo.jpg", "dir/Photo.JPG")
	wantFiles(t, m{"dir/": "", "dir/Photo.JPG": "x"}, a, b)
	b.move("dir", "Dir")
	settle(a, b)
	for _, d := range []*device{a, b} {
		if got := d.files(); len(got) != 2 || got["Dir/Photo.JPG"] != "x" && got["dir/Photo.JPG"] != "x" {
			t.Fatal(d.name, got)
		}
	}
}

// Another extension, a file in place of a folder, a folder in place of a file.
func TestTypeChanged(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.write("note.txt", "text")
	a.write("file", "file")
	a.write("folder/in", "in")
	settle(a, b)
	a.move("note.txt", "note.md")
	must(t, os.Remove(b.path("file")), os.RemoveAll(a.path("folder")))
	b.write("file/in", "in")
	a.write("folder", "file")
	wantFiles(t, m{"note.md": "text", "file/": "", "file/in": "in", "folder": "file"}, a, b)
}

func TestFolderRenamed(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.write("d/x", "x")
	a.write("d/in/y", "y")
	must(t, os.Mkdir(a.path("d/empty"), 0o777))
	settle(a, b)
	a.move("d", "e")
	wantFiles(t, m{"e/": "", "e/x": "x", "e/in/": "", "e/in/y": "y", "e/empty/": ""}, a, b)
	b.move("e", "f/g")
	wantFiles(t, m{"f/": "", "f/g/": "", "f/g/x": "x", "f/g/in/": "", "f/g/in/y": "y", "f/g/empty/": ""}, a, b)
}

// Renamed on both apart: both folders are there, whole.
func TestFolderRenamedApart(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.write("d/x", "x")
	settle(a, b)
	a.move("d", "by a")
	b.move("d", "by b")
	wantFiles(t, m{"by a/": "", "by a/x": "x", "by b/": "", "by b/x": "x"}, a, b)
}

func TestFolderRenamedAlike(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{conflict: folder.KeepBoth})
	a.write("d/x", "x")
	settle(a, b)
	a.move("d", "e")
	b.move("d", "e")
	wantFiles(t, m{"e/": "", "e/x": "x"}, a, b)
}

// Renamed here; there a file in it was changed, one made, and one deleted: what
// was changed and made stays in the folder of the old name.
func TestFolderRenamedAndUsed(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	for _, k := range []string{"changed", "same", "deleted"} {
		a.write("d/"+k, k)
	}
	settle(a, b)
	a.move("d", "e")
	later()
	b.write("d/changed", "by b")
	b.write("d/new", "by b")
	must(t, os.Remove(b.path("d/deleted")))
	wantFiles(t, m{
		"d/": "", "d/changed": "by b", "d/new": "by b",
		"e/": "", "e/changed": "changed", "e/same": "same", "e/deleted": "deleted",
	}, a, b)
}

func TestFolderDeleted(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.write("d/in/x", "x")
	a.write("keep", "k")
	must(t, os.Mkdir(a.path("empty"), 0o777))
	wantFiles(t, m{"d/": "", "d/in/": "", "d/in/x": "x", "keep": "k", "empty/": ""}, a, b)
	must(t, os.RemoveAll(b.path("d")), os.Remove(b.path("empty")))
	wantFiles(t, m{"keep": "k"}, a, b)
	old, err := a.f.Old() // and is to be had back
	must(t, err)
	if len(old) != 1 || old[0].Path != "d/in/x" {
		t.Fatal(old)
	}
	must(t, a.f.Restore(ctx, old[0]))
	wantFiles(t, m{"d/": "", "d/in/": "", "d/in/x": "x", "keep": "k"}, a, b)
}

func TestFolderDeletedAndUsed(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.write("d/x", "x")
	a.write("d/y", "y")
	settle(a, b)
	must(t, os.RemoveAll(a.path("d")))
	later()
	b.write("d/x", "changed")
	b.write("d/new", "new")
	wantFiles(t, m{"d/": "", "d/x": "changed", "d/new": "new"}, a, b)
}
