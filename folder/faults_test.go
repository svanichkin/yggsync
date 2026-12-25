package folder

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/disk"
	"github.com/svanichkin/yggsync/sourcetest"
)

// TestFaults: the disk does not take what is written, folders and files are
// closed to us, ours are deleted: when it is over, all are the same, whole. (Not Parallel: the disk fails for all.)
func TestFaults(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("nothing is closed to us")
	}
	was := disk.Sync
	defer func() { disk.Sync = was }()
	runs := uint64(25)
	if testing.Short() {
		runs = 5
	}
	for seed := range runs {
		r := rand.New(rand.NewPCG(seed, 8))
		var mu sync.Mutex
		one := 0
		set := func(n int) { mu.Lock(); one = n; mu.Unlock() }
		fr := rand.New(rand.NewPCG(seed, 9))
		disk.Sync = func(*os.File) error {
			mu.Lock()
			defer mu.Unlock()
			if one != 0 && fr.IntN(one) == 0 {
				return errors.New("the disk is ill")
			}
			return nil
		}
		o := Options{Conflict: Conflict(seed % 3), Text: func(string) bool { return seed%2 == 0 }}
		all := devices(t, o, "a", "b")
		names := []string{"x.txt", "d/x.txt", "d/in/y.txt", "e/z.txt"}
		for step := range 40 {
			d := all[r.IntN(2)]
			p := names[r.IntN(len(names))]
			if r.IntN(4) == 0 {
				_ = os.RemoveAll(d.path(p))
			} else if os.MkdirAll(filepath.Dir(d.path(p)), 0o777) == nil {
				_ = os.WriteFile(d.path(p), fmt.Appendf(nil, "%d\nsame\n", step), 0o666)
			}
			set(3 + r.IntN(20))
			closed := ""
			switch r.IntN(4) {
			case 0:
				closed = d.path([]string{".", "d", "d/in", "e", service, tmpDir, oldDir, idFile, stateFile, "x.txt"}[r.IntN(10)])
				if fi, err := os.Lstat(closed); err == nil {
					must(t, os.Chmod(closed, []fs.FileMode{0, 0o500, 0o400}[r.IntN(3)]))
					defer func(m fs.FileMode, p string) { _ = os.Chmod(p, m) }(fi.Mode().Perm(), closed)
				} else {
					closed = ""
				}
			case 1:
				_ = os.RemoveAll(d.path([]string{tmpDir, oldDir, stateFile}[r.IntN(3)]))
			}
			_ = d.Scan(ctx)
			_ = talk(all[0], all[1], 1<<40)
			if old, err := d.Old(); err == nil && len(old) > 0 && r.IntN(3) == 0 {
				_ = d.Restore(ctx, old[r.IntN(len(old))])
			}
			if w, err := d.Conflicts(); err == nil && len(w) > 0 && r.IntN(3) == 0 {
				_ = d.Resolve(ctx, w[0], Answer(r.IntN(3)))
			}
			if closed != "" {
				m := fs.FileMode(0o700)
				if fi, err := os.Lstat(closed); err == nil && !fi.IsDir() {
					m = 0o600
				}
				must(t, ignored(os.Chmod(closed, m), fs.ErrNotExist))
			}
		}
		set(0)
		for i := 0; ; i++ {
			err := errors.Join(all[0].Scan(ctx), all[1].Scan(ctx), talk(all[0], all[1], 1<<40), talk(all[1], all[0], 1<<40))
			if err == nil && i > 1 && maps.Equal(all[0].all(), all[1].all()) {
				break
			}
			if i > 30 {
				t.Fatal(seed, err, all[0].all(), all[1].all())
			}
			time.Sleep(20 * time.Millisecond)
		}
		for _, d := range all {
			must(t, d.n.Verify(ctx))
			must(t, d.Close())
		}
	}
}

func ignored(err, what error) error {
	if errors.Is(err, what) {
		return nil
	}
	return err
}

// What cannot be shared is refused, and holds nothing: the next Share is well.
func TestShareRefused(t *testing.T) {
	t.Parallel()
	n := sourcetest.NodeIn(t, "a", t.TempDir())
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	must(t, os.WriteFile(file, nil, 0o600))
	for _, p := range []string{file, filepath.Join(dir, "none")} {
		if _, err := Share(n, "docs", p, Options{}); err == nil {
			t.Fatal(p, " is shared")
		}
	}
	good := filepath.Join(dir, "good")
	must(t, os.Mkdir(good, 0o700))
	must(t, os.WriteFile(filepath.Join(good, service), nil, 0o600)) // ours cannot be made
	if _, err := Share(n, "docs", good, Options{}); err == nil {
		t.Fatal("shared with no place for ours")
	}
	must(t, os.Remove(filepath.Join(good, service)))
	f, err := Share(n, "docs", good, Options{})
	must(t, err)
	if _, err := Share(n, "docs", good, Options{}); !errors.Is(err, yggsync.ErrInUse) {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "other")
	must(t, os.Mkdir(other, 0o700))
	if _, err := Share(n, "docs", other, Options{Adopt: true}); err == nil {
		t.Fatal("two folders of one name")
	}
	must(t, f.Close())
	if f.Close() == nil {
		t.Fatal("closed twice")
	}
	// While it is away, all that is asked of it says so.
	f, err = Share(n, "docs", good, Options{})
	must(t, err)
	defer f.Close()
	must(t, os.Rename(good, good+"-away"))
	_, e1 := f.Old()
	_, e2 := f.Conflicts()
	for _, err := range []error{e1, e2, f.Restore(ctx, Old{Path: "x", File: filepath.Join(good, "x")}), f.Scan(ctx), f.Resolve(ctx, Unresolved{key: "x"}, Later)} {
		if !errors.Is(err, yggsync.ErrAway) {
			t.Fatal(err)
		}
	}
	must(t, os.Rename(good+"-away", good))
	if err := f.Restore(ctx, Old{Path: "x", File: filepath.Join(good, "none")}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	gone, stop := context.WithCancel(ctx)
	stop()
	if err := f.Scan(gone); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// The answers a Resolver may give, the wrong ones too.
func TestResolverAnswers(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		answer func(now, earlier string) string
		want   string
		waits  int
	}{
		"now":       {func(now, _ string) string { return now }, "later", 0},
		"earlier":   {func(_, earlier string) string { return earlier }, "earlier", 0},
		"none":      {func(now, _ string) string { return now + "-none" }, "later", 1},
		"a folder":  {func(now, _ string) string { return filepath.Dir(now) }, "later", 1},
		"a new one": {func(now, _ string) string { p := now + "-new"; _ = os.WriteFile(p, []byte("new"), 0o600); return p }, "new", 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			asked := make(chan struct{}, 100)
			a := open(t, "a", t.TempDir(), t.TempDir(), Options{Resolver: func(_ context.Context, now, earlier string) (string, error) {
				defer func() { asked <- struct{}{} }()
				return c.answer(now, earlier), nil
			}, Skip: func(p string, _ bool) bool { return strings.HasSuffix(p, "-new") }})
			b := open(t, "b", t.TempDir(), t.TempDir(), Options{Conflict: Ask})
			know(t, a, b)
			apart(t, a, b, "x.bin")
			<-asked
			until(t, func() bool {
				_ = a.Scan(ctx)
				_ = talk(a, b, 1<<40)
				w, err := a.Conflicts()
				return err == nil && len(w) == c.waits && a.read("x.bin") == c.want && b.read("x.bin") == c.want
			})
		})
	}
}
