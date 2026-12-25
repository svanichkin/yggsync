package text

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/disk"
	"github.com/svanichkin/yggsync/sourcetest"
)

func TestMain(m *testing.M) {
	disk.Sync = func(*os.File) error { return nil }
	os.Exit(m.Run())
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type app struct {
	mu   sync.Mutex
	vals map[string][]byte
	err  error
}

func newApp() *app { return &app{vals: map[string][]byte{}} }

func (a *app) Get(key string) ([]byte, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	v, ok := a.vals[key]
	return bytes.Clone(v), ok, a.err
}

func (a *app) Set(key string, value []byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err == nil {
		a.vals[key] = bytes.Clone(value)
	}
	return a.err
}

func (a *app) Delete(key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.vals, key)
	return a.err
}

func (a *app) Keys() ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Collect(maps.Keys(a.vals)), a.err
}

func (a *app) all() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return string(bytes.Join(slices.Collect(maps.Values(a.vals)), nil))
}

type device struct {
	*Text
	n    *yggsync.Node
	app  *app
	name string
	core string
}

func open(t testing.TB, name, core string, a *app, o Options) *device {
	t.Helper()
	n := sourcetest.NodeIn(t.(*testing.T), name, core)
	if o.Every == 0 {
		o.Every = time.Hour // by Flush alone
	}
	x, err := Share(n, "notes", a, o)
	must(t, err)
	return &device{x, n, a, name, core}
}

func (d *device) again(t *testing.T) *device {
	t.Helper()
	must(t, d.Close())
	must(t, d.n.Close())
	return open(t, d.name, d.core, d.app, Options{})
}

func devices(t *testing.T, names ...string) (all []*device) {
	t.Helper()
	for _, name := range names {
		all = append(all, open(t, name, t.TempDir(), newApp(), Options{}))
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

func (d *device) doc(t *testing.T, name string) *Doc {
	t.Helper()
	x, err := d.Open(name)
	must(t, err)
	return x
}

func meet(t *testing.T, a, b *device) {
	t.Helper()
	for _, d := range []*device{a, b} {
		for _, x := range d.docs {
			must(t, x.Flush())
		}
		must(t, d.kv.Scan(context.Background()))
	}
	sourcetest.Exchange(t, a.n, b.n)
	sourcetest.Exchange(t, a.n, b.n)
	for _, d := range []*device{a, b} {
		for _, x := range d.docs {
			x.Take()
		}
	}
}

func TestTogether(t *testing.T) {
	ds := devices(t, "a", "b")
	a, b := ds[0], ds[1]
	x := a.doc(t, "shopping/list")
	must(t, x.Edit(0, 0, "milk\nbread\n"))
	meet(t, a, b)
	y := b.doc(t, "shopping/list")
	if y.String() != "milk\nbread\n" {
		t.Fatalf("%q", y)
	}
	// Apart: in one line, in one place, and one deletes what the other adds to.
	must(t, x.Edit(0, 4, "Milk, 2 l"))
	must(t, x.Edit(x.Len(), 0, "eggs\n"))
	must(t, y.Edit(5, 5, "Bread"))
	must(t, y.Edit(y.Len(), 0, "tea\n"))
	meet(t, a, b)
	if x.String() != y.String() || !strings.HasPrefix(x.String(), "Milk, 2 l\nBread\n") || !strings.Contains(x.String(), "eggs\n") || !strings.Contains(x.String(), "tea\n") {
		t.Fatalf("%q, %q", x, y)
	}
	was := x.String()
	a, b = a.again(t), b.again(t)
	if got := a.doc(t, "shopping/list").String(); got != was {
		t.Fatalf("read again it is %q", got)
	}
	names, err := b.Docs()
	if err != nil || !slices.Equal(names, []string{"shopping/list"}) {
		t.Fatal(names, err)
	}
}

// Nothing of the others' comes in between the app and what it shows.
func TestTake(t *testing.T) {
	ds := devices(t, "a", "b")
	a, b := ds[0], ds[1]
	news := make(chan string, 10)
	b.opts.OnNews = func(name string) { news <- name }
	x, y := a.doc(t, "d"), b.doc(t, "d")
	must(t, x.Edit(0, 0, "one two"))
	must(t, x.Flush())
	must(t, a.kv.Scan(context.Background()))
	sourcetest.Exchange(t, a.n, b.n)
	if got := <-news; got != "d" || y.String() != "" {
		t.Fatal(got, y)
	}
	if e := y.Take(); !slices.Equal(e, []Edit{{0, 0, "one two"}}) || y.String() != "one two" || y.Take() != nil {
		t.Fatal(e, y)
	}
	for _, bad := range [][2]int{{-1, 0}, {8, 0}, {0, 8}, {3, 5}, {0, -1}} {
		if y.Edit(bad[0], bad[1], "x") == nil {
			t.Error(bad)
		}
	}
	if y.Edit(0, 0, "\xff") == nil || y.Set("\xff") == nil {
		t.Error("not UTF-8")
	}
}

func apply(s string, es []Edit) string {
	r := []rune(s)
	for _, e := range es {
		r = slices.Replace(r, e.Pos, e.Pos+e.Del, []rune(e.Ins)...)
	}
	return string(r)
}

// Several write anything anywhere, by Edit and Set, and meet in any order: the
// text is one in the end, on each as its edits told, and is so read anew. What
// one typed at once is not torn by others.
func TestAnyOrder(t *testing.T) {
	runs := 60
	if testing.Short() {
		runs = 10
	}
	for seed := range runs {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rnd := rand.New(rand.NewPCG(uint64(seed), 1))
			ds := devices(t, "a", "b", "c")
			shown := make([]string, len(ds))
			words := map[string]bool{}
			step := func(i int) {
				x := ds[i].doc(t, "d")
				shown[i] = apply(shown[i], x.Take())
				if shown[i] != x.String() {
					t.Fatalf("the edits told give %q, it is %q", shown[i], x)
				}
			}
			for n := range 120 {
				i := rnd.IntN(3)
				x := ds[i].doc(t, "d")
				switch rnd.IntN(8) {
				case 0, 1, 2, 3:
					w := fmt.Sprintf("<%dё%s>", n, strings.Repeat("я", rnd.IntN(4)))
					words[w] = true
					pos := rnd.IntN(x.Len() + 1)
					for k, r := range []rune(w) { // typed, one by one
						must(t, x.Edit(pos+k, 0, string(r)))
					}
				case 4:
					pos := rnd.IntN(x.Len() + 1)
					must(t, x.Edit(pos, min(rnd.IntN(12), x.Len()-pos), ""))
				case 5:
					r := []rune(x.String())
					for range 2 {
						at := rnd.IntN(len(r) + 1)
						r = slices.Insert(r, at, []rune("s\nt")...)
						at = rnd.IntN(len(r))
						r = slices.Delete(r, at, at+1)
					}
					must(t, x.Set(string(r)))
					if x.String() != string(r) {
						t.Fatalf("set to %q, it is %q", string(r), x)
					}
				case 6:
					must(t, x.Flush())
					if rnd.IntN(3) == 0 {
						ds[i] = ds[i].again(t)
						shown[i] = ds[i].doc(t, "d").String()
					}
				default:
					j := (i + 1 + rnd.IntN(2)) % 3
					for _, k := range []int{i, j} {
						must(t, ds[k].doc(t, "d").Flush())
						must(t, ds[k].kv.Scan(context.Background()))
					}
					sourcetest.Exchange(t, ds[i].n, ds[j].n)
					step(i)
					step(j)
				}
				shown[i] = ds[i].doc(t, "d").String()
			}
			for range 3 {
				meet(t, ds[0], ds[1])
				meet(t, ds[1], ds[2])
				meet(t, ds[2], ds[0])
			}
			want := ds[0].doc(t, "d").String()
			for i := range ds {
				if got := ds[i].doc(t, "d"); got.String() != want || !got.Whole() {
					t.Fatalf("%q\n%q", want, got)
				}
				ds[i] = ds[i].again(t)
				if got := ds[i].doc(t, "d"); got.String() != want || !got.Whole() || got.Len() != len([]rune(want)) {
					t.Fatalf("read anew: %q\n%q", want, got)
				}
			}
		})
	}
}

// Two typing in one place at once: not letter by letter in turns.
func TestNotTorn(t *testing.T) {
	ds := devices(t, "a", "b")
	x, y := ds[0].doc(t, "d"), ds[1].doc(t, "d")
	must(t, x.Edit(0, 0, "[]"))
	meet(t, ds[0], ds[1])
	for i := range 5 {
		must(t, x.Edit(1+i, 0, "x"))
		must(t, y.Edit(1+i, 0, "y"))
	}
	meet(t, ds[0], ds[1])
	if s := x.String(); s != y.String() || s != "[xxxxxyyyyy]" && s != "[yyyyyxxxxx]" {
		t.Fatal(s)
	}
}

func TestDelete(t *testing.T) {
	ds := devices(t, "a", "b")
	a, b := ds[0], ds[1]
	must(t, a.doc(t, "one").Edit(0, 0, "secret by a"))
	must(t, a.doc(t, "two").Edit(0, 0, "two"))
	meet(t, a, b)
	must(t, b.doc(t, "one").Edit(0, 0, "secret by b, "))
	meet(t, a, b)
	must(t, b.Delete("one"))
	must(t, b.Delete("two"))
	must(t, a.doc(t, "two").Edit(3, 0, " more")) // at the same time
	meet(t, a, b)
	meet(t, a, b)
	for _, d := range []*device{a, b} {
		if names, err := d.Docs(); err != nil || !slices.Equal(names, []string{"two"}) || d.doc(t, "two").String() != " more" {
			t.Fatal(names, err, d.doc(t, "two"))
		}
	}
	meet(t, a, b)
	if strings.Contains(a.app.all()+b.app.all(), "secret") {
		t.Fatal("what was deleted is kept")
	}
	// What has come and was not taken yet is deleted too.
	must(t, a.doc(t, "three").Edit(0, 0, "three"))
	b.doc(t, "three")
	must(t, a.doc(t, "three").Flush())
	must(t, a.kv.Scan(context.Background()))
	sourcetest.Exchange(t, a.n, b.n)
	must(t, b.Delete("three"))
	meet(t, a, b)
	if names, _ := a.Docs(); !slices.Equal(names, []string{"two"}) {
		t.Fatal(names)
	}
	must(t, a.doc(t, "one").Edit(0, 0, "anew"))
	meet(t, a, b)
	if names, _ := b.Docs(); len(names) != 2 || b.doc(t, "one").String() != "anew" {
		t.Fatal(names)
	}
}

// A store put back from a backup, with the core's folder or without, loses
// nothing written after it.
func TestBackup(t *testing.T) {
	ds := devices(t, "a", "b")
	a, b := ds[0], ds[1]
	x := a.doc(t, "d")
	must(t, x.Edit(0, 0, "before"))
	meet(t, a, b)
	backup := &app{vals: maps.Clone(a.app.vals)}
	must(t, x.Edit(6, 0, " after"))
	meet(t, a, b)
	must(t, a.Close())
	must(t, a.n.Close())
	a = open(t, "a", t.TempDir(), backup, Options{})
	know(t, a, b)
	x = a.doc(t, "d")
	must(t, x.Edit(0, 0, "new "))
	must(t, b.doc(t, "d").Edit(0, 0, "b "))
	meet(t, a, b)
	meet(t, a, b)
	s := x.String()
	if s != b.doc(t, "d").String() || !strings.HasSuffix(s, "before after") || !strings.Contains(s, "new ") || !strings.Contains(s, "b ") {
		t.Fatalf("%q, %q", s, b.doc(t, "d"))
	}
}

func TestLong(t *testing.T) {
	ds := devices(t, "a", "b")
	a, b := ds[0], ds[1]
	long := strings.Repeat("строка текста\n", 40_000) // 1 MB
	x := a.doc(t, "d")
	must(t, x.Edit(0, 0, long))
	must(t, x.Edit(7, 0, "!"))
	must(t, x.Flush())
	if len(a.app.vals) < 20 {
		t.Fatal(len(a.app.vals))
	}
	for k, v := range a.app.vals {
		if len(v) > 2*maxValue+4*maxOnce {
			t.Fatal(k, len(v))
		}
	}
	y := b.doc(t, "d")
	meet(t, a, b)
	if y.String() != x.String() || y.Len() != len([]rune(long))+1 {
		t.Fatal(y.Len())
	}
	// Opened many times, its values grow no longer either.
	for range 5 {
		a = a.again(t)
		x = a.doc(t, "d")
		must(t, x.Edit(0, 0, strings.Repeat("a", 3*maxOnce)))
	}
	must(t, x.Flush())
	for k, v := range a.app.vals {
		if len(v) > 2*maxValue+4*maxOnce {
			t.Fatal(k, len(v))
		}
	}
}

func TestStoreFails(t *testing.T) {
	told := make(chan error, 100)
	a := open(t, "a", t.TempDir(), newApp(), Options{Every: time.Millisecond, OnError: func(_ string, err error) { told <- err }})
	x := a.doc(t, "d")
	bad := errors.New("no")
	a.app.mu.Lock()
	a.app.err = bad
	a.app.mu.Unlock()
	must(t, x.Edit(0, 0, "text"))
	if err := <-told; !errors.Is(err, bad) {
		t.Fatal(err)
	}
	if err := x.Close(); !errors.Is(err, bad) {
		t.Fatal(err)
	}
	must(t, x.Edit(4, 0, "!")) // it is open still
	a.app.mu.Lock()
	a.app.err = nil
	a.app.mu.Unlock()
	must(t, x.Close())
	if got := a.doc(t, "d").String(); got != "text!" {
		t.Fatal(got)
	}
}

// Another device sees what is typed without anything being called for it.
func TestLive(t *testing.T) {
	a := open(t, "a", t.TempDir(), newApp(), Options{Every: 5 * time.Millisecond})
	news := make(chan string, 100)
	b := open(t, "b", t.TempDir(), newApp(), Options{OnNews: func(name string) { news <- name }})
	know(t, a, b)
	x, y := net.Pipe()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	sa, sb := a.n.Connect(ctx, x, b.n.Address()), b.n.Connect(ctx, y, a.n.Address())
	defer sa.Close()
	defer sb.Close()
	go sa.Run(ctx)
	go sb.Run(ctx)
	doc, seen := a.doc(t, "d"), b.doc(t, "d")
	for i, r := range "hello" {
		must(t, doc.Edit(i, 0, string(r)))
		for seen.String() != "hello"[:i+1] {
			select {
			case <-news:
				seen.Take()
			case <-time.After(20 * time.Second):
				t.Fatalf("%q", seen)
			}
		}
	}
}

func FuzzDecode(f *testing.F) {
	q := newSequence()
	w := q.writer("w")
	s := &section{w: w}
	s.add(op{kind: opInsert, size: 3, text: []rune("abc")})
	s.add(op{kind: opDelete, size: 1, kills: []ids{{id{w, 1}, 1}}})
	s.add(op{kind: opInsert, size: 1, left: id{w, 2}, text: []rune("d")})
	s.add(op{kind: opGone, size: 1})
	q.apply(s)
	f.Add(encode([]*section{s}))
	f.Add(encode([]*section{s.forget()}))
	f.Fuzz(func(t *testing.T, b []byte) {
		start := time.Now()
		defer func() {
			if d := time.Since(start); d > 2*time.Second {
				t.Fatal("too long: ", d)
			}
		}()
		d := &Doc{seq: newSequence(), waiting: map[*writer]*section{}}
		all, err := decode(b, d.seq)
		if err != nil {
			return
		}
		d.take(all)
		if n := len([]rune(d.seq.String())); n != d.seq.size {
			t.Fatal(n, d.seq.size)
		}
		again, err := decode(encode(all), newSequence())
		if err != nil || len(again) != len(all) {
			t.Fatal(err)
		}
		if _, err := join(b, encode(all)); err != nil {
			t.Fatal(err)
		}
	})
}

// A long document written in many places, as after years.
func BenchmarkEdit(b *testing.B) {
	d := &Doc{t: &Text{wake: make(chan struct{}, 1)}, name: "d", seq: newSequence(), waiting: map[*writer]*section{}}
	rnd := rand.New(rand.NewPCG(1, 1))
	d.edit(0, 0, []rune(strings.Repeat("word ", 100_000)))
	for range 20_000 {
		d.edit(rnd.IntN(d.seq.size), rnd.IntN(3), []rune("new"))
	}
	n := 0
	for s := d.seq.first; s != nil; s = s.after {
		n++
	}
	b.ReportMetric(float64(n), "spans")
	one := func() { d.edit(rnd.IntN(d.seq.size), 1, []rune("x")) }
	for b.Loop() {
		one()
	}
}
