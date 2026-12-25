package folder

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/disk"
)

func fails(t *testing.T, err, with error) {
	t.Helper()
	if !errors.Is(err, with) {
		t.Fatalf("%v, not %v", err, with)
	}
}

type notice struct {
	key string
	err error
}

// heard is a node whose errors are kept.
func heard(t *testing.T, dir string) (*yggsync.Node, func() []notice) {
	t.Helper()
	var mu sync.Mutex
	var all []notice
	n, err := yggsync.Open(yggsync.Config{Dir: dir, Address: "201::1", OnError: func(_, key string, err error) {
		mu.Lock()
		defer mu.Unlock()
		all = append(all, notice{key, err})
	}})
	must(t, err)
	t.Cleanup(func() { n.Close() })
	return n, func() []notice {
		mu.Lock()
		defer mu.Unlock()
		out := all
		all = nil
		return out
	}
}

// The node's own folder has its key: it is never shared, however it is named.
func TestOverlap(t *testing.T) {
	root := t.TempDir()
	state := filepath.Join(root, "docs", "state")
	n, _ := heard(t, state)
	docs := filepath.Join(root, "docs")
	in := filepath.Join(state, "in", "deep")
	must(t, os.MkdirAll(in, 0o700))
	bad := map[string]string{"the same": state, "around": docs, "far around": root, "in it": in}
	if err := os.Symlink(docs, filepath.Join(root, "link")); err == nil {
		bad["a link"] = filepath.Join(root, "link")
		bad["through a link"] = filepath.Join(root, "link", "state")
	}
	if _, err := os.Stat(filepath.Join(root, "DOCS")); err == nil {
		bad["other letters"] = filepath.Join(root, "DOCS")
	}
	t.Chdir(state)
	bad["relative"] = ".."
	bad["here"] = "."
	bad["not there, in it"] = filepath.Join(state, "none", "deep")
	for name, dir := range bad {
		if _, err := Share(n, "docs", dir, Options{}); !errors.Is(err, ErrOverlap) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Nothing was written, nothing was looked at.
	must(t, filepath.WalkDir(root, func(p string, e fs.DirEntry, err error) error {
		if err == nil && e.Name() == service {
			t.Error("made: ", p)
		}
		return err
	}))
	if len(n.Items("docs")) != 0 {
		t.Error(n.Items("docs"))
	}
}

// Folders side by side are apart, those of names alike too.
func TestNeighbours(t *testing.T) {
	root := t.TempDir()
	n, told := heard(t, filepath.Join(root, "docs-state"))
	docs := filepath.Join(root, "docs")
	must(t, os.Mkdir(docs, 0o700))
	must(t, os.WriteFile(filepath.Join(docs, "f"), []byte("1"), 0o600))
	f, err := Share(n, "docs", docs, Options{})
	must(t, err)
	defer f.Close()
	if got := n.Items("docs"); len(got) != 1 || got[0].Key != "f" {
		t.Fatal(got)
	}
	if got := told(); len(got) != 0 {
		t.Fatal(got)
	}
}

// The folder comes back, by a link, as one with the node's own in it: it is
// not looked into.
func TestOverlapLater(t *testing.T) {
	root := t.TempDir()
	disk1, disk2, link := filepath.Join(root, "1"), filepath.Join(root, "2"), filepath.Join(root, "link")
	must(t, os.Mkdir(disk1, 0o700))
	must(t, os.Mkdir(disk2, 0o700))
	if err := os.Symlink(disk1, link); err != nil {
		t.Skip(err)
	}
	n, told := heard(t, filepath.Join(disk2, "state"))
	must(t, os.WriteFile(filepath.Join(disk1, "f"), []byte("1"), 0o600))
	f, err := Share(n, "docs", link, Options{})
	must(t, err)
	defer func() { f.Close() }()
	must(t, os.CopyFS(disk2, os.DirFS(disk1))) // the same id is there
	must(t, os.Remove(link))
	fails(t, f.Scan(ctx), yggsync.ErrAway)
	must(t, os.Symlink(disk2, link))
	told()
	fails(t, f.Scan(ctx), ErrOverlap)
	if got := told(); len(got) != 1 || !errors.Is(got[0].err, ErrOverlap) {
		t.Fatal(got)
	}
	if got := n.Items("docs"); len(got) != 1 {
		t.Fatal(got)
	}
	fails(t, n.Changed(ctx, "docs", "state/device.json"), ErrOverlap)
	must(t, f.Close())
	_, err = Share(n, "docs", link, Options{})
	fails(t, err, ErrOverlap)
	must(t, os.Remove(link))
	must(t, os.Symlink(disk1, link))
	f, err = Share(n, "docs", link, Options{})
	must(t, err)
	if got := n.Items("docs"); len(got) != 1 {
		t.Fatal(got)
	}
}

// What the first look at the folder came upon is told, and Share goes on.
func TestFirstScanTold(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip()
	}
	n, told := heard(t, t.TempDir())
	dir := t.TempDir()
	refused := "sub/" + strings.ToUpper(service) // a name of ours, in other letters
	must(t, os.Mkdir(filepath.Join(dir, "sub"), 0o700))
	must(t, os.WriteFile(filepath.Join(dir, refused), nil, 0o600))
	must(t, os.WriteFile(filepath.Join(dir, "f"), nil, 0o600))
	must(t, os.Mkdir(filepath.Join(dir, "shut"), 0))
	f, err := Share(n, "docs", dir, Options{})
	must(t, err)
	defer f.Close()
	got := told()
	has := func(key string, what error) bool {
		return slices.ContainsFunc(got, func(x notice) bool { return x.key == key && errors.Is(x.err, what) })
	}
	if !has(refused, yggsync.ErrRefused) || !has("shut", fs.ErrPermission) {
		t.Fatal(got)
	}
	// Once, while it lasts; and again when it comes again.
	if f.Scan(ctx) == nil {
		t.Fatal("Scan is silent")
	}
	if got = told(); has(refused, yggsync.ErrRefused) {
		t.Fatal(got)
	}
	must(t, os.Rename(filepath.Join(dir, refused), filepath.Join(dir, "ab")))
	_ = f.Scan(ctx)
	must(t, os.Rename(filepath.Join(dir, "ab"), filepath.Join(dir, refused)))
	_ = f.Scan(ctx)
	if got = told(); !has(refused, yggsync.ErrRefused) {
		t.Fatal(got)
	}
	// The whole of it.
	must(t, os.Chmod(dir, 0o300))
	defer os.Chmod(dir, 0o700)
	if f.Scan(ctx) == nil {
		t.Fatal("Scan is silent")
	}
	if got = told(); !has("", fs.ErrPermission) {
		t.Fatal(got)
	}
	must(t, f.Close())
	g, err := Share(n, "docs", dir, Options{})
	must(t, err)
	defer g.Close()
	if got = told(); !has("", fs.ErrPermission) {
		t.Fatal("not told by Share: ", got)
	}
}

// No locks for the folder: the app is told, and it goes on. An error of the
// system is no "in use".
func TestFolderNoLock(t *testing.T) {
	was := disk.LockUser
	defer func() { disk.LockUser = was }()
	n, told := heard(t, t.TempDir())
	dir := t.TempDir()
	broken := errors.New("out of files")
	disk.LockUser = func(string) (io.Closer, error) { return nil, broken }
	_, err := Share(n, "docs", dir, Options{})
	fails(t, err, broken)
	if errors.Is(err, yggsync.ErrInUse) {
		t.Fatal(err)
	}
	disk.LockUser = func(string) (io.Closer, error) { return io.NopCloser(nil), disk.ErrNoLock }
	f, err := Share(n, "docs", dir, Options{})
	must(t, err)
	defer f.Close()
	if got := told(); len(got) != 1 || !errors.Is(got[0].err, yggsync.ErrNoLock) || !strings.Contains(got[0].err.Error(), dir) {
		t.Fatal(got)
	}
}

// A folder given up leaves its files; shared again, it is joined with what the
// others have.
func TestForget(t *testing.T) {
	a, b := two(t, Options{})
	a.write("f", "1")
	meet(t, a, b)
	if Forget(a.n, "docs") == nil {
		t.Fatal("given up while it is shared")
	}
	must(t, a.Close())
	for range 2 {
		must(t, Forget(a.n, "docs"))
	}
	left, _ := filepath.Glob(filepath.Join(a.n.Dir(), "index", "*"))
	known, _ := filepath.Glob(filepath.Join(a.n.Dir(), "folder", "*"))
	if len(left)+len(known) != 0 || a.read("f") != "1" {
		t.Fatal(left, known)
	}
	b.write("g", "2")
	b.scan()
	f, err := Share(a.n, "docs", a.dir, Options{})
	must(t, err)
	a.Folder = f
	meet(t, a, b)
	same(t, map[string]string{"f": "1", "g": "2"}, a, b)
}
