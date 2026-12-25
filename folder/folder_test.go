package folder

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/disk"
	"github.com/svanichkin/yggsync/sourcetest"
)

var ctx = context.Background()

func TestMain(m *testing.M) {
	disk.Sync = func(*os.File) error { return nil } // seconds, on a busy disk
	locks, err := os.MkdirTemp("", "yggsync-locks")
	if err != nil {
		panic(err)
	}
	disk.LockUser = func(name string) (io.Closer, error) { return disk.Lock(filepath.Join(locks, name)) }
	code := m.Run()
	_ = os.RemoveAll(locks)
	os.Exit(code)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type device struct {
	*Folder
	t    *testing.T
	n    *yggsync.Node
	name string
	core string
}

// open begins a device, or begins it again.
func open(t *testing.T, name, core, dir string, o Options) *device {
	t.Helper()
	n := sourcetest.NodeIn(t, name, core)
	f, err := Share(n, "docs", dir, o)
	must(t, err)
	d := &device{f, t, n, name, core}
	t.Cleanup(func() { d.Close() })
	return d
}

func (d *device) again(o Options) *device {
	d.t.Helper()
	must(d.t, d.Close())
	must(d.t, d.n.Close())
	return open(d.t, d.name, d.core, d.dir, o)
}

func devices(t *testing.T, o Options, names ...string) []*device {
	t.Helper()
	var all []*device
	for _, name := range names {
		all = append(all, open(t, name, t.TempDir(), t.TempDir(), o))
	}
	know(t, all...)
	return all
}

func know(t *testing.T, all ...*device) {
	t.Helper()
	for _, a := range all {
		for _, b := range all {
			if a != b {
				must(t, a.n.Add(b.n.Address()))
			}
		}
	}
}

func two(t *testing.T, o Options) (a, b *device) {
	t.Helper()
	all := devices(t, o, "a", "b")
	return all[0], all[1]
}

// later is for the next file written to be of a later time: those go by steps, and are
// behind the clock (by 25 ms on a busy Linux).
func later() {
	f := must2(os.CreateTemp("", "later"))
	defer os.Remove(f.Name())
	defer f.Close()
	for now := time.Now(); ; time.Sleep(time.Millisecond) {
		must2(f.WriteAt([]byte{1}, 0))
		if must2(f.Stat()).ModTime().Sub(now) > 2*time.Millisecond {
			return
		}
	}
}

func (d *device) path(p string) string { return filepath.Join(d.dir, filepath.FromSlash(p)) }

func (d *device) write(p, data string) {
	d.t.Helper()
	must(d.t, os.MkdirAll(filepath.Dir(d.path(p)), 0o777))
	must(d.t, os.WriteFile(d.path(p), []byte(data), 0o666))
}

func (d *device) read(p string) string {
	b, err := os.ReadFile(d.path(p))
	if err != nil {
		return "! " + err.Error()
	}
	return string(b)
}

func (d *device) scan() {
	d.t.Helper()
	must(d.t, d.Scan(ctx))
}

// all is what a person sees: files with their content, folders with "/".
func (d *device) all() map[string]string {
	d.t.Helper()
	out := map[string]string{}
	must(d.t, filepath.WalkDir(d.dir, func(p string, e fs.DirEntry, err error) error {
		if err != nil || p == d.dir {
			return err
		}
		k, _ := filepath.Rel(d.dir, p)
		k = filepath.ToSlash(k)
		if k == service {
			return fs.SkipDir
		}
		if d.doubles && strings.HasPrefix(e.Name(), double) {
			return nil
		}
		if e.IsDir() {
			out[k+"/"] = ""
			return nil
		}
		b, err := os.ReadFile(p)
		out[k] = string(b)
		return err
	}))
	return out
}

func meet(t *testing.T, a, b *device) {
	t.Helper()
	a.scan()
	b.scan()
	for range 2 {
		sourcetest.Exchange(t, a.n, b.n)
	}
}

func same(t *testing.T, want map[string]string, all ...*device) {
	t.Helper()
	for _, d := range all {
		if got := d.all(); !maps.Equal(got, want) {
			t.Fatalf("%s has %v, not %v", d.name, got, want)
		}
	}
}

func TestSource(t *testing.T) {
	t.Parallel()
	sourcetest.Run(t, func(t *testing.T) yggsync.Source {
		return content{open(t, "s", t.TempDir(), t.TempDir(), Options{}).Folder}
	})
}

func TestSync(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("one.txt", "one")
	a.write("sub/deep/two.txt", "two")
	a.write("big.bin", strings.Repeat("0123456789abcdef", 200_000))
	must(t, os.Mkdir(a.path("empty"), 0o777))
	must(t, os.Chmod(a.path("one.txt"), 0o755))
	when := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	must(t, os.Chtimes(a.path("one.txt"), when, when))
	meet(t, a, b)
	same(t, a.all(), b)
	fi, err := os.Stat(b.path("one.txt"))
	must(t, err)
	if !fi.ModTime().Equal(when) || runtime.GOOS != "windows" && fi.Mode()&0o111 == 0 {
		t.Fatal(fi.ModTime(), when, fi.Mode())
	}

	b.write("one.txt", "one, by b")
	must(t, os.Rename(b.path("sub"), b.path("moved")))
	must(t, os.Remove(b.path("empty")))
	meet(t, a, b)
	same(t, map[string]string{
		"one.txt": "one, by b", "moved/": "", "moved/deep/": "", "moved/deep/two.txt": "two",
		"big.bin": strings.Repeat("0123456789abcdef", 200_000),
	}, a, b)
	old, err := a.Old()
	must(t, err)
	got := map[string]bool{}
	for _, o := range old {
		data, err := os.ReadFile(o.File)
		must(t, err)
		got[o.Path+": "+string(data)] = o.Deleted
	}
	if !maps.Equal(got, map[string]bool{"one.txt: one": false, "sub/deep/two.txt: two": true}) {
		t.Fatal(got)
	}
	for _, o := range old {
		if o.Path == "one.txt" {
			must(t, a.Restore(ctx, o))
		}
	}
	meet(t, a, b)
	if b.read("one.txt") != "one" {
		t.Fatal(b.read("one.txt"))
	}
}

// Nothing is read again, and nothing said to be changed, when nothing was.
func TestQuiet(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("d/a.txt", "a")
	meet(t, a, b)
	time.Sleep(2 * timeStep) // one changed just now is read once more
	meet(t, a, b)
	x, _ := a.n.Item("docs", "d/a.txt")
	y, _ := b.n.Item("docs", "d/a.txt")
	for range 3 {
		meet(t, a, b)
	}
	b = b.again(Options{})
	b.scan()
	x2, _ := a.n.Item("docs", "d/a.txt")
	y2, _ := b.n.Item("docs", "d/a.txt")
	if x != x2 || y != y2 {
		t.Fatal(x, x2, y, y2)
	}
}

func TestFolderDeleted(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	for _, p := range []string{"d/1", "d/2", "d/in/3"} {
		a.write(p, p)
	}
	a.write("d/.DS_Store", "junk")
	meet(t, a, b)
	b.write("d/.DS_Store", "junk")
	must(t, os.RemoveAll(a.path("d")))
	meet(t, a, b)
	same(t, map[string]string{}, a, b)
	meet(t, a, b)
	same(t, map[string]string{}, a, b)
	if len(b.state.Wait) != 0 {
		t.Fatal(b.state.Wait)
	}
}

// A file put into a folder deleted on the other device keeps the folder.
func TestFolderDeletedAndUsed(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("d/1", "1")
	meet(t, a, b)
	must(t, os.RemoveAll(a.path("d")))
	later()
	b.write("d/new", "new")
	meet(t, a, b)
	meet(t, a, b)
	same(t, map[string]string{"d/": "", "d/new": "new"}, a, b)
}

func TestDiskAway(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("1", "1")
	a.write("d/2", "2")
	meet(t, a, b)
	aside := b.dir + "-aside"
	for _, empty := range []bool{false, true} {
		must(t, os.Rename(b.dir, aside))
		if empty { // the place a disk is mounted at
			must(t, os.Mkdir(b.dir, 0o777))
		}
		if err := b.Scan(ctx); !errors.Is(err, yggsync.ErrAway) || !b.Waiting() {
			t.Fatal("it is not there, and is not waited for")
		}
		b = b.again(Options{}) // begun while away
		if !b.Waiting() {
			t.Fatal("begun with no disk, it does not wait")
		}
		a.write("3", "3"+a.read("3"))
		a.scan()
		sourcetest.Exchange(t, a.n, b.n)
		a.scan()
		if len(a.all()) != 4 {
			t.Fatal("deleted on the other device: ", a.all())
		}
		if empty {
			es, err := os.ReadDir(b.dir)
			must(t, err)
			if len(es) != 0 {
				t.Fatal("written to the place of the disk: ", es)
			}
			must(t, os.Remove(b.dir))
		}
		must(t, os.Rename(aside, b.dir))
		meet(t, a, b)
		if b.Waiting() {
			t.Fatal("it is back")
		}
		same(t, a.all(), b)
	}
	// All of it deleted in the folder itself is deleted.
	must(t, os.RemoveAll(b.path("d")))
	must(t, os.Remove(b.path("1")))
	must(t, os.Remove(b.path("3")))
	meet(t, a, b)
	same(t, map[string]string{}, a, b)
}

func TestWatchDiskBack(t *testing.T) {
	t.Parallel()
	a, _ := two(t, Options{Every: 10 * time.Millisecond})
	aside := a.dir + "-aside"
	must(t, os.Rename(a.dir, aside))
	c, stop := context.WithCancel(ctx)
	done := make(chan error)
	go func() { done <- a.Watch(c) }()
	defer func() { stop(); <-done }()
	until(t, a.Waiting)
	must(t, os.WriteFile(filepath.Join(aside, "new"), []byte("new"), 0o666))
	must(t, os.Rename(aside, a.dir))
	until(t, func() bool { _, ok := a.n.Item("docs", "new"); return ok && !a.Waiting() })
}

func until(t *testing.T, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("it did not come")
		}
	}
}

func TestFirstNeedsFolder(t *testing.T) {
	t.Parallel()
	n := sourcetest.Node(t, "a")
	if _, err := Share(n, "docs", filepath.Join(t.TempDir(), "none"), Options{}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestAdopt(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("1", "1")
	meet(t, a, b)
	must(t, b.Close())
	must(t, b.n.Close())
	b = open(t, "b", b.core, t.TempDir(), Options{Adopt: true})
	b.write("2", "2")
	meet(t, a, b)
	same(t, map[string]string{"1": "1", "2": "2"}, a, b)
}

func TestSkip(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("keep", "keep")
	a.write("build/out", "out")
	a.write("a.tmp", "tmp")
	meet(t, a, b)
	o := Options{Skip: func(p string, dir bool) bool { return p == "build" && dir || strings.HasSuffix(p, ".tmp") }}
	a = a.again(o)
	a.write("build/out", "another")
	must(t, os.Remove(a.path("a.tmp")))
	a.write("b.tmp", "tmp")
	meet(t, a, b)
	same(t, map[string]string{"keep": "keep", "build/": "", "build/out": "out", "a.tmp": "tmp"}, b)
	same(t, map[string]string{"keep": "keep", "build/": "", "build/out": "another", "b.tmp": "tmp"}, a)
}

func TestOutside(t *testing.T) {
	t.Parallel()
	a := devices(t, Options{}, "a")[0]
	out := t.TempDir()
	if err := os.Symlink(out, a.path("link")); err != nil {
		t.Skip(err)
	}
	c := content{a.Folder}
	for _, k := range []string{"../x", "/etc/x", "a/../../x", "a//x", "", ".", "link/x", "link", ".yggsync/id", ".yggsync/tmp/x", ".YGGSYNC/id", "a/.yggsync/x", ".yggsync/conflicts/x", "a\x00b", "и\u0306"} {
		if _, err := c.Put(yggsync.Item{Key: k, Size: 1}, strings.NewReader("x"), ""); err == nil {
			t.Errorf("%q is written", k)
		}
		if err := c.Remove(k, "x"); err == nil {
			t.Errorf("%q is removed", k)
		}
	}
	es, err := os.ReadDir(out)
	must(t, err)
	if len(es) != 0 {
		t.Fatal(es)
	}
	a.scan()
	if _, ok := a.n.Item("docs", "link"); ok {
		t.Fatal("a link is synced")
	}
}

func TestNames(t *testing.T) {
	t.Parallel()
	for name, ok := range map[string]bool{
		"a": true, "con": false, "CON.txt": false, "con .txt": false, "console": true, "com1": false, "com1.log": false, "com10": true, "lpt9": false, "lpt": true,
		"COM¹": false, "a:b": false, "a.": false, "a ": false, "a?": false, "a\\b": false, "a\tb": false, ".a": true, "nul": false, "comet": true, "lptx": true,
	} {
		if windowsAllows(name) != ok {
			t.Errorf("%q: %v", name, !ok)
		}
	}
}

func TestUnicode(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	apart, one := "и\u0306.txt", "й.txt"
	a.write("д/"+apart, "x")
	meet(t, a, b)
	if b.read("д/"+one) != "x" {
		t.Fatal(b.all())
	}
	b.write("д/"+one, "y")
	meet(t, a, b)
	if a.read("д/"+apart) != "y" || len(a.all()) != 2 {
		t.Fatal(a.all())
	}
	must(t, os.Remove(b.path("д/"+one)))
	meet(t, a, b)
	same(t, map[string]string{"д/": ""}, a, b)
}

func TestCase(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("dir/photo.jpg", "x")
	meet(t, a, b)
	must(t, os.Rename(a.path("dir/photo.jpg"), a.path("dir/Photo.jpg")))
	meet(t, a, b)
	meet(t, a, b)
	same(t, map[string]string{"dir/": "", "dir/Photo.jpg": "x"}, a, b)
	if !a.anyCase {
		return
	}
	_, err := content{a.Folder}.Put(yggsync.Item{Key: "dir/PHOTO.jpg", Size: 1}, strings.NewReader("y"), "")
	if err == nil || a.read("dir/Photo.jpg") != "x" {
		t.Fatal("one name is written over another: ", err)
	}
}

func TestFileAndFolder(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("x", "file")
	b.write("x/in", "in")
	meet(t, a, b)
	meet(t, a, b)
	got := a.all()
	same(t, got, b)
	if len(got) != 3 || got["x/in"] != "in" {
		t.Fatal(got)
	}
	for k, v := range got {
		if strings.HasPrefix(k, "x (conflict ") && v != "file" {
			t.Fatal(got)
		}
	}
}

// The system's own files come from no device, one that sends them included.
func TestJunkComes(t *testing.T) {
	t.Parallel()
	a := devices(t, Options{}, "a")[0]
	for _, k := range []string{".DS_Store", "d/._.DS_Store", "Thumbs.db", "._.yggsync"} {
		if _, err := (content{a.Folder}).Put(yggsync.Item{Key: k, Size: 1}, strings.NewReader("x"), ""); !errors.Is(err, yggsync.ErrIgnored) {
			t.Error(k, err)
		}
	}
}

// "._x" is a file as any, but where macOS keeps the attributes of x in it.
func TestDoubles(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("x", "x")
	a.write("._x", "of x")
	a.write("d/._alone", "alone")
	meet(t, a, b)
	same(t, map[string]string{"x": "x", "._x": "of x", "d/": "", "d/._alone": "alone"}, a, b)
	b.mu.Lock()
	b.doubles = true // as on a disk with no place for attributes
	b.mu.Unlock()
	must(t, os.WriteFile(b.path("._x"), []byte("the system's"), 0o666))
	b.write("d/._alone", "changed")
	a.write("._x", "another")
	meet(t, a, b)
	meet(t, a, b)
	if a.read("._x") != "another" || b.read("._x") != "the system's" || a.read("d/._alone") != "changed" {
		t.Fatal(a.all(), b.read("._x"))
	}
	must(t, os.Remove(b.path("._x"))) // taken away by the system with x
	must(t, os.Remove(b.path("x")))
	meet(t, a, b)
	if a.read("x") == "x" {
		t.Fatal(a.all())
	}
}

// A folder takes the place of a file on the device that did not change it.
func TestFileBecomesFolder(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("x", "file")
	a.write("y/in", "in")
	meet(t, a, b)
	must(t, os.Remove(a.path("x")))
	a.write("x/in", "in")
	must(t, os.RemoveAll(a.path("y")))
	a.write("y", "file")
	for range 3 {
		meet(t, a, b)
	}
	same(t, map[string]string{"x/": "", "x/in": "in", "y": "file"}, a, b)
}

func TestOldExpires(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("1", "1")
	meet(t, a, b)
	a.write("1", "11")
	meet(t, a, b)
	old, err := b.Old()
	must(t, err)
	if len(old) != 1 {
		t.Fatal(old)
	}
	long := b.path(oldDir + "/" + time.Now().Add(-31*24*time.Hour).UTC().Format(oldTime) + " deleted")
	must(t, os.MkdirAll(long, 0o777))
	must(t, os.WriteFile(filepath.Join(long, "x"), nil, 0o666))
	b = b.again(Options{})
	if old, err = b.Old(); err != nil || len(old) != 1 || old[0].Path != "1" {
		t.Fatal(old, err)
	}
	b = b.again(Options{KeepOld: -1})
	a.write("1", "111")
	meet(t, a, b)
	if old, err = b.Old(); err != nil || len(old) != 0 {
		t.Fatal(old, err)
	}
}

// Ended between the two renames of a disk with no links.
func TestSwap(t *testing.T) {
	t.Parallel()
	a := devices(t, Options{}, "a")[0]
	a.write(oldDir+"/x/f", "f")
	a.write(tmpDir+"/swap-1", "f\x00"+oldDir+"/x/f")
	a.write(tmpDir+"/put-1", "half")
	a = a.again(Options{})
	if a.read("f") != "f" || len(must2(os.ReadDir(a.path(tmpDir)))) != 0 {
		t.Fatal(a.all())
	}
}

func must2[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// Section 14 of the spec: anything of ours may be deleted at any time.
func TestOursDeleted(t *testing.T) {
	t.Parallel()
	for _, what := range []string{stateFile, tmpDir, oldDir, conflicts, "core"} {
		for _, closed := range []bool{true, false} {
			t.Run(filepath.Base(what)+map[bool]string{true: " closed", false: " open"}[closed], func(t *testing.T) {
				a, b := two(t, Options{})
				a.write("1", "1")
				a.write("d/2", "2")
				meet(t, a, b)
				if what == "core" {
					must(t, b.Close())
					must(t, b.n.Close())
					must(t, os.RemoveAll(filepath.Join(b.core, "folder")))
					b = open(t, "b", b.core, b.dir, Options{})
				} else {
					if closed {
						must(t, b.Close())
						must(t, b.n.Close())
					}
					must(t, os.RemoveAll(b.path(what)))
					if closed {
						b = open(t, "b", b.core, b.dir, Options{})
					}
				}
				a.write("1", "11")
				b.write("3", "3")
				meet(t, a, b)
				same(t, map[string]string{"1": "11", "d/": "", "d/2": "2", "3": "3"}, a, b)
			})
		}
	}
}

// A disk that keeps no "executable" (as Windows) leaves it be on the others,
// and knows a file from a folder.
func TestNoExec(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	b.probed, b.noExec = true, true
	a.write("run", "1")
	a.write("plain", "1")
	a.write("y/in", "in")
	must(t, os.Chmod(a.path("run"), 0o755))
	meet(t, a, b)
	b.write("run", "2")
	must(t, os.RemoveAll(b.path("y")))
	b.write("y", "file")
	b.write("plain", "2")
	for range 2 {
		meet(t, a, b)
	}
	same(t, map[string]string{"run": "2", "plain": "2", "y": "file"}, a, b)
	for p, exec := range map[string]bool{"run": true, "y": false, "plain": false} {
		if must2(os.Stat(a.path(p))).Mode()&0o111 != 0 != exec {
			t.Error(p, !exec)
		}
	}
}

// A file damaged by the disk, with its time and size as they were, is taken
// from the other device; the damaged one goes to the old ones.
func TestDamaged(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("f.bin", "whole")
	meet(t, a, b)
	time.Sleep(2 * timeStep)
	b.scan() // it is known what it is: no change of this very moment
	was := must2(content{b.Folder}.Stat("f.bin"))
	b.write("f.bin", "whale")
	b.mu.Lock()
	b.said["f.bin"] = twin{realStamp(must2(os.Lstat(b.path("f.bin")))), was.Stamp}
	b.mu.Unlock()
	must(t, b.n.Mend(ctx, 0))
	meet(t, a, b)
	same(t, map[string]string{"f.bin": "whole"}, a, b)
	if old := must2(b.Old()); len(old) != 1 || string(must2(os.ReadFile(old[0].File))) != "whale" {
		t.Fatal(old)
	}
}

// What cannot be read is not deleted on the others.
func TestUnreadable(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip()
	}
	a, b := two(t, Options{})
	a.write("d/in/f", "f")
	a.write("g", "g")
	meet(t, a, b)
	must(t, os.Chmod(b.path("d"), 0))
	defer os.Chmod(b.path("d"), 0o755)
	b.write("h", "h")
	if err := b.Scan(ctx); err == nil {
		t.Fatal("nothing is told of it")
	}
	a.scan()
	_ = talk(a, b, 1<<40)
	if got := a.all(); got["d/in/f"] != "f" || got["h"] != "h" {
		t.Fatal(got)
	}
	must(t, os.Chmod(b.path("d"), 0o755))
	meet(t, a, b)
	same(t, a.all(), b)
}
