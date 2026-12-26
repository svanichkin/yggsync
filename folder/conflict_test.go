package folder

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/svanichkin/yggsync"
)

// apart changes a file on both, on b later.
func apart(t *testing.T, a, b *device, p string) {
	t.Helper()
	a.write(p, "earlier")
	later()
	b.write(p, "later")
	meet(t, a, b)
}

func waiting(t *testing.T, d *device) []Unresolved {
	t.Helper()
	all, err := d.Conflicts()
	must(t, err)
	return all
}

func TestNewest(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	apart(t, a, b, "d/x.bin")
	same(t, map[string]string{"d/": "", "d/x.bin": "later"}, a, b)
	old, err := a.Old()
	must(t, err)
	if len(old) != 1 || must2(os.ReadFile(old[0].File))[0] != 'e' {
		t.Fatal(old)
	}
}

func TestKeepBoth(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{Rule: func(p string) Conflict {
		if strings.HasPrefix(p, "d/") {
			return KeepBoth
		}
		return Newest
	}, CopyWord: "конфликт"})
	apart(t, a, b, "d/x.tar")
	apart(t, a, b, "y")
	got := a.all()
	same(t, got, b)
	if len(got) != 4 || got["d/x.tar"] != "later" {
		t.Fatal(got)
	}
	for k, v := range got {
		if v == "earlier" && !(strings.HasPrefix(k, "d/x (конфликт 20") && strings.HasSuffix(k, ").tar")) {
			t.Fatal(k)
		}
	}
}

func TestAsk(t *testing.T) {
	t.Parallel()
	for answer, want := range map[Answer]string{Later: "later", Earlier: "earlier", Both: "later"} {
		a, b := two(t, Options{Conflict: Ask})
		apart(t, a, b, "d/x.bin")
		same(t, map[string]string{"d/": "", "d/x.bin": "later"}, a, b)
		x, y := waiting(t, a), waiting(t, b)
		if len(x) != 1 || len(y) != 1 || x[0].Path != "d/x.bin" || x[0].key != y[0].key || string(must2(os.ReadFile(y[0].Earlier))) != "earlier" {
			t.Fatal(x, y)
		}
		must(t, a.Resolve(ctx, x[0], answer))
		if err := a.Resolve(ctx, x[0], answer); !errors.Is(err, fs.ErrNotExist) {
			t.Fatal(err)
		}
		meet(t, a, b)
		if n := len(waiting(t, a)) + len(waiting(t, b)); n != 0 {
			t.Fatal("it waits still: ", n)
		}
		same(t, a.all(), b)
		if n := len(a.all()); a.read("d/x.bin") != want || n != 2 && answer != Both || n != 3 && answer == Both {
			t.Fatal(answer, a.all())
		}
		if es, _ := os.ReadDir(b.path(conflicts)); len(es) != 0 {
			t.Fatal("empty folders are left: ", es)
		}
	}
}

func TestResolver(t *testing.T) {
	t.Parallel()
	for _, both := range []bool{false, true} {
		var calls atomic.Int32
		join := func(_ context.Context, now, earlier string) (string, error) {
			if calls.Add(1) == 1 {
				return "", errors.New("not now")
			}
			out := filepath.Join(filepath.Dir(filepath.Dir(earlier)), "..", "..", "..", "joined")
			x, err := os.ReadFile(earlier)
			y, err2 := os.ReadFile(now)
			if err := errors.Join(err, err2); err != nil {
				return "", err // the other device has answered
			}
			return out, os.WriteFile(out, append(x, y...), 0o666)
		}
		a := open(t, "a", t.TempDir(), t.TempDir(), Options{Resolver: join})
		o := Options{Conflict: Ask}
		if both {
			o.Resolver = join
		}
		b := open(t, "b", t.TempDir(), t.TempDir(), o)
		know(t, a, b)
		apart(t, a, b, "x.bin")
		until(t, func() bool { return calls.Load() > 0 })
		apart(t, a, b, "y.bin")
		if !both { // the one it had no answer to is asked of when the folder is shared anew
			until(t, func() bool { return a.read("y.bin") == "earlierlater" && len(waiting(t, a)) == 1 })
			if n := calls.Load(); n != 2 {
				t.Fatal("asked ", n)
			}
		}
		must(t, a.Close())
		a = a.again(Options{Resolver: join})
		until(t, func() bool {
			meet(t, a, b)
			return len(waiting(t, a))+len(waiting(t, b)) == 0
		})
		meet(t, a, b)
		same(t, a.all(), b)
		if a.read("x.bin") != "earlierlater" || a.read("y.bin") != "earlierlater" {
			t.Fatal(a.all())
		}
	}
}

// A file changed while the Resolver thinks is not lost.
func TestResolverLate(t *testing.T) {
	t.Parallel()
	var a *device
	var calls atomic.Int32
	thinking := make(chan struct{}, 10)
	goOn := make(chan struct{})
	a = open(t, "a", t.TempDir(), t.TempDir(), Options{Resolver: func(_ context.Context, now, earlier string) (string, error) {
		if calls.Add(1) == 1 {
			thinking <- struct{}{}
			<-goOn
			return earlier, nil
		}
		return now, nil
	}})
	b := open(t, "b", t.TempDir(), t.TempDir(), Options{Conflict: Ask})
	know(t, a, b)
	apart(t, a, b, "x.bin")
	<-thinking
	a.write("x.bin", "written meanwhile")
	close(goOn)
	until(t, func() bool { return len(waiting(t, a)) == 0 })
	meet(t, a, b)
	same(t, map[string]string{"x.bin": "written meanwhile"}, a, b)
}

func TestTextMerged(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("n.txt", "1\n2\n3\n4\n5\n")
	meet(t, a, b)
	a.write("n.txt", "one\n2\n3\n4\n5\n")
	b.write("n.txt", "1\n2\n3\n4\nfive\n")
	meet(t, a, b)
	same(t, map[string]string{"n.txt": "one\n2\n3\n4\nfive\n"}, a, b)
}

func TestMergeText(t *testing.T) {
	t.Parallel()
	const base = "a\nb\nc\nd\ne\n"
	for _, c := range [][3]string{
		{"a\nb\nc\nd\ne\nf\n", "0\na\nb\nc\nd\ne\n", "0\na\nb\nc\nd\ne\nf\n"},
		{"a\nc\nd\ne\n", "a\nb\nc\nd\n", "a\nc\nd\n"},
		{"a\nb\nX\nd\ne\n", "a\nb\nX\nd\ne\n", "a\nb\nX\nd\ne\n"},
		{"a\nb\nX\nd\ne\n", "a\nb\nY\nd\ne\n", "!"},
		{"a\nB\nc\nd\ne\n", "a\nb\nC\nd\ne\n", "!"}, // side by side
		{"a\nb\nX\nc\nd\ne\n", "a\nb\nY\nc\nd\ne\n", "!"},
		{"a\nB\nc\nd\ne\n", "a\nb\nc\nD\ne\n", "a\nB\nc\nD\ne\n"},
		{base, "new\n", "new\n"},
		{"", "a\nb\nc\nd\nE\n", "!"},
		{"a\nb\nc\nd\ne", "A\nb\nc\nd\ne\n", "A\nb\nc\nd\ne"},
		{"a\n\xff\nc\nd\ne\n", base, "!"},
	} {
		for range 2 {
			got, err := mergeText("", []byte(base), []byte(c[0]), []byte(c[1]))
			if c[2] == "!" && !errors.Is(err, yggsync.ErrUnmerged) || c[2] != "!" && (err != nil || string(got) != c[2]) {
				t.Errorf("%q and %q: %q, %v", c[0], c[1], got, err)
			}
			c[0], c[1] = c[1], c[0]
		}
	}
	if _, err := mergeText("", nil, []byte("a"), []byte("b")); !errors.Is(err, yggsync.ErrUnmerged) {
		t.Error(err)
	}
	for p, yes := range map[string]bool{"a/n.TXT": true, "Makefile": true, "a.json": false, "a.xml": false, "x": false, ".txt": false, "a.png": false} {
		if IsText(p) != yes {
			t.Error(p)
		}
	}
}

// The Resolver is not asked before the later version is in place.
func TestResolverWaits(t *testing.T) {
	t.Parallel()
	calls := 0
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{Conflict: Ask})
	a.opts.Resolver = func(context.Context, string, string) (string, error) { // asked here alone
		calls++
		return "", errors.New("no")
	}
	a.write("f", "f")
	a.scan()
	a.write(conflicts+"/1-2-x/f", "e")
	a.scan()
	it, _ := a.n.Item("docs", "f")
	c := Unresolved{Path: "f", key: conflicts + "/1-2-x/f", later: it.Modified + 1}
	if err := a.answer(ctx, c); err != nil || calls != 0 || !a.isAwaited("f") {
		t.Fatal(err, calls)
	}
	c.later--
	err := a.answer(ctx, c)
	for errors.Is(err, yggsync.ErrChanged) { // as solve.Run does: the file is a new one
		err = a.answer(ctx, c)
	}
	if err == nil || calls != 1 {
		t.Fatal(err, calls)
	}
}
