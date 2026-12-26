package folder

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
)

// The Resolver's answer is one of the two by whatever path it names it: nothing is taken away.
func TestResolverOtherPath(t *testing.T) {
	t.Parallel()
	for _, want := range []string{"later", "earlier"} {
		for _, other := range []string{"link", "letters"} {
			links := t.TempDir()
			path := func(p string) string {
				if other == "letters" {
					return filepath.Join(filepath.Dir(p), strings.ToUpper(filepath.Base(p)))
				}
				link := filepath.Join(links, "link")
				_ = os.Remove(link)
				must(t, os.Symlink(filepath.Dir(p), link))
				return filepath.Join(link, filepath.Base(p))
			}
			a := open(t, "a", t.TempDir(), t.TempDir(), Options{Resolver: func(_ context.Context, now, earlier string) (string, error) {
				if want == "earlier" {
					now = earlier
				}
				return path(now), nil
			}})
			b := open(t, "b", t.TempDir(), t.TempDir(), Options{Conflict: Ask})
			know(t, a, b)
			a.write("probe", "")
			if _, err := os.Stat(a.path("PROBE")); other == "letters" && err != nil {
				continue // here they are two names
			}
			must(t, os.Remove(a.path("probe")))
			apart(t, a, b, "f.bin")
			until(t, func() bool {
				meet(t, a, b)
				return len(waiting(t, a))+len(waiting(t, b)) == 0
			})
			meet(t, a, b)
			same(t, map[string]string{"f.bin": want}, a, b)
			old, err := a.Old() // replaced, and as the version that waited: whatever the answer
			must(t, err)
			old = slices.DeleteFunc(old, func(o Old) bool { return string(must2(os.ReadFile(o.File))) != "earlier" })
			if len(old) != 2 {
				t.Fatal(want, other, old)
			}
		}
	}
}

// Earlier is not put over a file that came after the user was asked.
func TestResolveChanged(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b, "f.bin")
	c := waiting(t, a)[0]
	later()
	b.write("f.bin", "newer")
	meet(t, a, b)
	if err := a.Resolve(ctx, c, Earlier); !errors.Is(err, yggsync.ErrChanged) || a.read("f.bin") != "newer" {
		t.Fatal(err, a.read("f.bin"))
	}
	must(t, a.Resolve(ctx, waiting(t, a)[0], Earlier))
	meet(t, a, b)
	same(t, map[string]string{"f.bin": "earlier"}, a, b)

	// One deleted since is another too; asked anew, it is put back.
	apart(t, a, b, "g.bin")
	c = waiting(t, a)[0]
	must(t, os.Remove(a.path("g.bin")))
	if err := a.Resolve(ctx, c, Earlier); !errors.Is(err, yggsync.ErrChanged) {
		t.Fatal(err)
	}
	must(t, a.Resolve(ctx, waiting(t, a)[0], Earlier))
	meet(t, a, b)
	same(t, map[string]string{"f.bin": "earlier", "g.bin": "earlier"}, a, b)
}

func TestConflictsOrder(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{Conflict: Ask})
	for name, year := range map[string]int{"a.bin": 2020, "b.bin": 1999, "c.bin": 1960} {
		at := time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
		a.write(name, "earlier")
		must(t, os.Chtimes(a.path(name), at, at))
		b.write(name, "later")
	}
	meet(t, a, b)
	var got []string
	for _, c := range waiting(t, a) {
		got = append(got, c.Path)
	}
	if strings.Join(got, " ") != "c.bin b.bin a.bin" {
		t.Fatal(got)
	}
}

// Of many at a time each is done, or gives way to another; none takes another's file.
func TestRestoreAtOnce(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("f.bin", strings.Repeat("1", 1<<20))
	meet(t, a, b)
	later()
	a.write("f.bin", "2")
	meet(t, a, b)
	old, err := b.Old()
	must(t, err)
	var wg sync.WaitGroup
	for range 40 {
		wg.Go(func() {
			if err := b.Restore(ctx, old[0]); err != nil && !errors.Is(err, yggsync.ErrChanged) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if b.read("f.bin") != strings.Repeat("1", 1<<20) {
		t.Fatal("not restored")
	}
}

// A conflict settled, or answered, where the disk keeps no "executable" takes it from
// neither of the two on the others.
func TestConflictNoExec(t *testing.T) {
	t.Parallel()
	for _, exec := range []bool{true, false} { // whether the earlier one is; the later is not so
		for _, rule := range []Conflict{KeepBoth, Ask} {
			for _, answer := range []Answer{Earlier, Both} {
				a, b := two(t, Options{Conflict: rule})
				lo, hi := a, b // lo settles it
				if a.n.Address() > b.n.Address() {
					lo, hi = b, a
				}
				chmod := func(x bool) {
					mode := fs.FileMode(0o644)
					if x {
						mode = 0o755
					}
					must(t, os.Chmod(hi.path("run"), mode))
				}
				hi.write("run", "0")
				chmod(!exec)
				meet(t, a, b)
				lo.mu.Lock()
				lo.probed, lo.noExec = true, true
				lo.mu.Unlock()
				hi.write("run", "earlier")
				chmod(exec)
				later()
				lo.write("run", "later")
				meet(t, a, b)
				if rule == Ask {
					must(t, lo.Resolve(ctx, waiting(t, lo)[0], answer))
				}
				meet(t, a, b)
				found := false
				for p, data := range hi.all() {
					if data != "earlier" && data != "later" {
						t.Fatal(hi.all())
					}
					is := must2(os.Stat(hi.path(p))).Mode()&0o111 != 0
					if is != (exec == (data == "earlier")) {
						t.Error(exec, rule, answer, p, data, is)
					}
					found = found || data == "earlier"
				}
				if !found {
					t.Error(exec, rule, answer, hi.all())
				}
			}
		}
	}
}

// A Scan as the Resolver works on a file that has just come is no change of it: it is not
// asked twice.
func TestResolverAskedOnce(t *testing.T) {
	t.Parallel()
	in, goOn := make(chan bool, 9), make(chan bool)
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{Resolver: func(_ context.Context, _, earlier string) (string, error) {
		in <- true
		<-goOn
		return earlier, nil
	}})
	b := open(t, "b", t.TempDir(), t.TempDir(), Options{Conflict: Ask})
	know(t, a, b)
	apart(t, a, b, "f.bin")
	<-in
	time.Sleep(2 * timeStep)
	a.scan()
	close(goOn)
	until(t, func() bool { return len(waiting(t, a)) == 0 })
	if len(in) != 0 || a.read("f.bin") != "earlier" {
		t.Fatal(len(in), a.read("f.bin"))
	}
}
