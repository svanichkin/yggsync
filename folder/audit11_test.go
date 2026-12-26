package folder

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
)

// Of files changed at one and the same time the one not in place waits, on both.
func TestAskOfOneMoment(t *testing.T) {
	t.Parallel()
	for _, more := range []time.Duration{0, time.Millisecond} {
		a, b := two(t, Options{Conflict: Ask})
		at := time.UnixMilli(1_700_000_000_000)
		for i, d := range []*device{a, b} {
			d.write("f.bin", "by "+d.name)
			must(t, os.Chtimes(d.path("f.bin"), at, at.Add(time.Duration(i)*more)))
		}
		meet(t, a, b)
		x, y := waiting(t, a), waiting(t, b)
		if len(x) != 1 || len(y) != 1 || x[0].Path != "f.bin" || a.read("f.bin") == string(must2(os.ReadFile(x[0].Earlier))) {
			t.Fatal(more, x, y)
		}
	}
}

// Two Resolvers with two answers, of a long file too: one of them stays, and nobody is
// asked of it again.
func TestTwoResolvers(t *testing.T) {
	t.Parallel()
	for _, size := range []int{1, 2 << 20} {
		var asked atomic.Int32
		by := func(name string) Options {
			return Options{Resolver: func(_ context.Context, now, earlier string) (string, error) {
				asked.Add(1)
				if name == "a" {
					return earlier, nil
				}
				out := filepath.Join(t.TempDir(), "answer")
				return out, os.WriteFile(out, []byte(strings.Repeat("b", size)), 0o600)
			}}
		}
		a, b := open(t, "a", t.TempDir(), t.TempDir(), by("a")), open(t, "b", t.TempDir(), t.TempDir(), by("b"))
		know(t, a, b)
		a.write("f.bin", strings.Repeat("1", size))
		later()
		b.write("f.bin", strings.Repeat("2", size))
		meet(t, a, b)
		until(t, func() bool {
			meet(t, a, b)
			return len(waiting(t, a))+len(waiting(t, b)) == 0
		})
		meet(t, a, b)
		same(t, a.all(), b)
		if got := a.read("f.bin"); len(a.all()) != 1 || got[0] != '1' && got[0] != 'b' || asked.Load() > 2 {
			t.Fatal(len(a.all()), got[:1], asked.Load())
		}
	}
}

func TestResolveInOnChange(t *testing.T) {
	t.Parallel()
	var ds [2]*device
	var done atomic.Int32
	for i, name := range []string{"a", "b"} {
		seed := sha256.Sum256([]byte(name))
		key := ed25519.NewKeyFromSeed(seed[:])
		n, err := yggsync.Open(yggsync.Config{Dir: t.TempDir(), Key: key, Address: yggsync.AddressOf(key.Public().(ed25519.PublicKey)), OnChange: func(string, string) {
			c, stop := context.WithTimeout(ctx, 5*time.Second)
			defer stop()
			all, _ := ds[i].Conflicts()
			for _, x := range all {
				if err := ds[i].Resolve(c, x, Later); err != nil {
					t.Error(err)
				}
				done.Add(1)
			}
		}})
		must(t, err)
		t.Cleanup(func() { n.Close() })
		f, err := Share(n, "docs", t.TempDir(), Options{Conflict: Ask})
		must(t, err)
		t.Cleanup(func() { f.Close() })
		ds[i] = &device{f, t, n, name, ""}
	}
	know(t, ds[:]...)
	apart(t, ds[0], ds[1], "x.bin")
	apart(t, ds[1], ds[0], "x.bin")
	if done.Load() == 0 {
		t.Fatal("no conflict")
	}
}

// A place for an old version that cannot be looked at is an error, not looked for for ever.
func TestOldPlaceUnknown(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("no such permissions")
	}
	t.Parallel()
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{})
	r, err := os.OpenRoot(a.dir)
	must(t, err)
	defer r.Close()
	name := strings.Repeat("x", 300) // longer than a system takes
	ended := make(chan error, 1)
	go func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		_, err := a.oldPlace(r, name, "replaced")
		ended <- err
	}()
	select {
	case err := <-ended:
		if err == nil || errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("it looks on")
	}
}

// With its answer in place, and the version that waited there still, for the program was
// killed between the two, the Resolver is not asked again.
func TestAnsweredInPart(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{Conflict: Ask})
	apart(t, a, b, "f.bin")
	c := waiting(t, a)[0]
	now, _ := a.n.Item("docs", "f.bin")
	waits, _ := a.n.Item("docs", c.key)
	a.write("f.bin", "answer")
	it, err := (content{a.Folder}).Stat("f.bin")
	must(t, err)
	must(t, a.told(it, [2]string{now.ID, waits.ID}))
	a.opts.Resolver = func(context.Context, string, string) (string, error) {
		t.Error("asked")
		return "", errors.New("no")
	}
	must(t, a.answer(ctx, c))
	if all := a.all(); len(waiting(t, a)) != 0 || all["f.bin"] != "answer" {
		t.Fatal(all)
	}
}
