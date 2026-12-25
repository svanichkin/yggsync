//go:build darwin || linux

package folder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/sourcetest"
)

func setUmask(octal string) { syscall.Umask(int(must2(strconv.ParseInt(octal, 8, 32)))) }

// The times of files go by steps: one written twice within a step, of the same size,
// is read whole all the same, by the next Scan.
func TestWrittenTwiceInAStep(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	for i := range 60 {
		name := fmt.Sprint("f", i)
		a.write(name, "1")
		a.setAttr(name, tag, "1")
		must(t, a.n.Changed(ctx, "docs", name))
		must(t, a.n.Changed(ctx, "docs#attrs", name))
		a.write(name, "2")
		a.setAttr(name, tag, "2")
	}
	if err := a.n.Verify(ctx); err != nil {
		t.Fatal("a change is taken for damage: ", err)
	}
	time.Sleep(2 * timeStep)
	meet(t, a, b)
	for i := range 60 {
		name := fmt.Sprint("f", i)
		if got := b.read(name); got != "2" {
			t.Fatal(name, got)
		}
		sameAttrs(t, name, map[string]string{tag: "2"}, a, b)
	}
	must(t, a.n.Verify(ctx))
}

// Nor is what comes from another device put over the second change unseen.
func TestWrittenTwiceNotLost(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{Conflict: KeepBoth})
	for i := range 60 {
		name := fmt.Sprint("f", i)
		b.write(name, "3")
		a.write(name, "1")
		must(t, a.n.Changed(ctx, "docs", name))
		a.write(name, "2")
	}
	b.scan()
	sourcetest.Exchange(t, a.n, b.n)
	meet(t, a, b)
	for _, d := range []*device{a, b} {
		n := map[string]int{}
		for _, v := range d.all() {
			n[v]++
		}
		if n["2"] != 60 || n["3"] != 60 {
			t.Fatal(d.name, n)
		}
	}
}

// Read just after its change, a file is to be had at once, and later too, with no
// Scan in between; and is read again once.
func TestReadOnceMore(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	var x yggsync.Item
	for i := 0; !strings.HasSuffix(x.Stamp, "~"); i++ { // on a busy machine a look may be late
		if i == 100 {
			t.Fatal(x.Stamp)
		}
		a.write("f", "1")
		a.scan()
		x, _ = a.n.Item("docs", "f")
	}
	time.Sleep(2 * timeStep)
	sourcetest.Exchange(t, a.n, b.n)
	if got := b.read("f"); got != "1" {
		t.Fatal(got)
	}
	a.scan()
	y, _ := a.n.Item("docs", "f")
	if y.Stamp+"~" != x.Stamp || len(a.fresh) != 0 {
		t.Fatal(x.Stamp, y.Stamp, a.fresh)
	}
	was := a.events()
	a.scan()
	if z, _ := a.n.Item("docs", "f"); z != y || a.events() != was {
		t.Fatal(z)
	}
	// Its attributes too leave it be, and are no end of it.
	a.write("f", "22")
	a.scan()
	it, err := (attrs{a.Folder}).Put(yggsync.Item{Key: "f"}, strings.NewReader(string(encode(map[string][]byte{tag: {1}}))), "")
	must(t, err)
	time.Sleep(2 * timeStep)
	a.scan()
	if z, _ := a.n.Item("docs", "f"); strings.HasSuffix(z.Stamp, "~") {
		t.Fatal(z, it)
	}
	// One gone is not remembered.
	a.write("g", "1")
	a.scan()
	must(t, os.Remove(a.path("g")))
	a.scan()
	if _, ok := a.fresh["g"]; ok {
		t.Fatal(a.fresh)
	}
}

// A long file that came is not read again for it.
func TestLongNotReadAgain(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	must(t, os.WriteFile(a.path("film"), make([]byte, readAgain+1), 0o644))
	at := time.Now().Truncate(time.Second).Add(-500 * time.Millisecond) // not of whole seconds
	must(t, os.Chtimes(a.path("film"), at, at))
	meet(t, a, b)
	if it, _ := b.n.Item("docs", "film"); it.Size == 0 || strings.HasSuffix(it.Stamp, "~") {
		t.Fatal(it)
	}
}

// Close does not wait for the end of a Scan, nor of the reading of a long file.
func TestCloseInScan(t *testing.T) {
	t.Parallel()
	for name, fill := range map[string]func(a *device){
		"long": func(a *device) {
			w := must2(os.Create(a.path("film")))
			must(t, w.Truncate(64<<30)) // with nothing in it: a minute at the least
			must(t, w.Close())
		},
		"many": func(a *device) {
			for i := range 5000 {
				a.write(fmt.Sprint("f", i), "1")
			}
		},
	} {
		t.Run(name, func(t *testing.T) { closeInScan(t, fill) })
	}
}

func closeInScan(t *testing.T, fill func(a *device)) {
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{})
	fill(a)
	got := make(chan error, 1)
	go func() { got <- a.Scan(context.Background()) }()
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	must(t, a.Close())
	if d := time.Since(start); d > 10*time.Second {
		t.Fatal(d)
	}
	if err := <-got; !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// A folder that was open, and is closed by one that came, is noted before.
func TestClosingFolder(t *testing.T) {
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{})
	must(t, os.Mkdir(a.path("d"), 0o755))
	must(t, os.Chmod(a.path("d"), 0o755))
	it := must2(content{a.Folder}.Stat("d"))
	it.Private = true
	must2(content{a.Folder}.Put(it, strings.NewReader(""), it.Stamp))
	if fi := must2(os.Stat(a.path("d"))); fi.Mode()&0o077 != 0 {
		t.Fatal(fi.Mode())
	}
	if b := must2(os.ReadFile(a.path(closingFile))); !strings.Contains(string(b), `"key":"d"`) {
		t.Fatal(string(b))
	}
}

// What closing noted counts for the state it was written after alone.
func TestClosingNoted(t *testing.T) {
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{})
	r := must2(a.open())
	defer r.Close()
	a.mu.Lock()
	must(t, a.closing(r, "x"))
	must(t, a.closing(r, conflicts+"/1-2/x"))
	a.mu.Unlock()
	line := must2(os.ReadFile(a.path(closingFile)))
	again := func() (held map[string]map[string]held) {
		a.state = state{}
		must2(a.load(r.ReadFile))
		return a.state.Held
	}
	if h := again(); len(h) != 1 || !h["x"][attrPrivate].Not {
		t.Fatal(h)
	}
	// One closed for all stays so.
	for _, f := range []map[string]held{{attrPrivate: {Value: []byte{}}}, {attrPrivate: {Not: true, Has: true}}} {
		must(t, os.WriteFile(a.path(stateFile), must2(json.Marshal(state{Held: map[string]map[string]held{"x": f}})), 0o600))
		if h := again()["x"][attrPrivate]; h.Not != f[attrPrivate].Not {
			t.Fatal(h)
		}
	}
	must(t, a.flush())
	if _, err := os.Stat(a.path(closingFile)); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	// Told to be closed for all since, and killed before the file went.
	a.mu.Lock()
	a.drop("x", attrPrivate)
	a.mu.Unlock()
	must(t, a.flush())
	must(t, os.WriteFile(a.path(closingFile), append(line, "{\"nth"...), 0o600))
	if h := again(); len(h) != 0 {
		t.Fatal(h)
	}
}
