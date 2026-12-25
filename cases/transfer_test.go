package cases

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/kv"
	"github.com/svanichkin/yggsync/sourcetest"
)

func TestSentBothWays(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		a.put("one", "from a")
		b.put("two", "from b")
		want(t, m{"one": "from a", "two": "from b"}, a, b)
		a.put("two", "changed by a")
		b.put("one", "changed by b")
		want(t, m{"one": "changed by b", "two": "changed by a"}, a, b)
	})
}

func TestAnyContent(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		all := m{
			"empty": "", "bytes": "\x00\x01\xff\xfe|\n\n# \r\n", "Привет, 世界 🙂": "Текст на русском\n", "json": `{"a": [1, 2.50, null]}`,
			"with spaces and 'quotes'": " ", "long": strings.Repeat("0123456789abcdef", 60_000), // near the longest value of kv
		}
		i := 0
		for k, v := range all {
			[]*device{a, b}[i%2].put(k, v)
			i++
		}
		want(t, all, a, b)
	})
}

func TestMany(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		all := m{}
		for i := range 300 {
			k := fmt.Sprint("note ", i)
			all[k] = fmt.Sprint("text ", i)
			[]*device{a, b}[i%2].put(k, all[k])
		}
		want(t, all, a, b)
	})
}

func TestDeleted(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		a.put("x", "1")
		a.put("y", "1")
		want(t, m{"x": "1", "y": "1"}, a, b)
		b.del("x")
		want(t, m{"y": "1"}, a, b)
		a.put("x", "again")
		want(t, m{"x": "again", "y": "1"}, a, b)
	})
}

// A connection that breaks at any place, on either side or both: what is there
// is whole, the old one or the new; the next connection brings the rest.
func TestCutOff(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, b *device) {
		long := strings.Repeat("long text ", 30_000)
		a.put("long", "0"+long)
		a.put("x", "0")
		b.put("y", "0")
		settle(a, b)
		was := m{"long": "0" + long, "x": "0", "y": "0"}
		broken := 0
		for i := 1; i <= 24; i++ {
			v := fmt.Sprint(i)
			now := m{"long": v + long, "x": v, "y": v, "new " + v: v}
			a.put("long", now["long"])
			a.put("x", v)
			b.put("y", v)
			b.put("new "+v, v)
			a.scan()
			b.scan()
			n := int64(i * i * 700) // from the first words to after the last
			cut := [][2]int64{{n, whole}, {whole, n}, {n, n}}[i%3]
			if _, err := talk(a, b, cut[0], cut[1]); err != nil {
				broken++
			}
			for _, d := range []*device{a, b} {
				for k, got := range d.notes() {
					if got != was[k] && got != now[k] {
						t.Fatalf("cut at %v: %s has %q of %d bytes, neither the old nor the new", cut, k, got[:min(9, len(got))], len(got))
					}
				}
			}
			maps.Copy(was, now)
			want(t, was, a, b)
		}
		if broken < 8 || broken == 24 {
			t.Fatal("cut off ", broken, " times: the places are not all along the way")
		}
	})
}

// What came of a large file before the connection broke is not sent again.
func TestCutOffGoesOn(t *testing.T) {
	t.Parallel()
	a, b := newDevice(t, "a", files, rule{}), newDevice(t, "b", files, rule{})
	know(t, a, b)
	b.scan()
	const size = 20 << 20
	a.write("film", random(size))
	a.scan()
	went, err := talk(a, b, size*3/4*4/3, whole) // bytes go as text, 4 for 3
	if _, err2 := os.Stat(b.path("film")); err == nil || err2 == nil {
		t.Fatal("not broken off: ", err, err2)
	}
	b.off()
	b.on(false) // and the program ended
	rest, err := talk(a, b, whole, whole)
	must(t, err)
	if b.files()["film"] != a.files()["film"] || went < size/2 || rest > size*3/4 {
		t.Fatalf("%d bytes went, then %d of %d", went, rest, size)
	}
	settle(a, b)
}

// Values that are not the same there and back are not synced, and told of; the
// rest is.
func TestFormRefuses(t *testing.T) {
	t.Parallel()
	a, b := newDevice(t, "a", files, rule{}), newDevice(t, "b", base, rule{})
	told := &problems{}
	b.off()
	b.n = nodeTelling(t, b, told)
	must(t, b.share(false))
	know(t, a, b)
	a.write("good.md", head+"text")
	a.write("bad.md", "no title")
	a.write("photo.jpg", "not of the kind")
	a.write("sub/deep.md", head+"not of the kind")
	settle(a, b)
	if got := b.notes(); !maps.Equal(got, m{"good": "text"}) || !told.has(yggsync.ErrRefused) {
		t.Fatal(got, told.all)
	}
	must(t, b.db.Set("odd", []byte("no title either")))
	if err := b.s.Scan(ctx); !errors.Is(err, yggsync.ErrRefused) {
		t.Fatal(err)
	}
	a.write("bad.md", head+"mended")
	must(t, b.db.Delete("odd"))
	settle(a, b)
	if got := b.notes(); !maps.Equal(got, m{"good": "text", "bad": "mended"}) || len(a.files()) != 5 {
		t.Fatal(got, a.files())
	}
}

func nodeTelling(t *testing.T, d *device, to *problems) *yggsync.Node {
	t.Helper()
	n, err := yggsync.Open(yggsync.Config{Dir: d.core, Key: keyOf(d.name), Address: addressOf(d.name), OnError: to.add})
	must(t, err)
	t.Cleanup(func() { n.Close() })
	return n
}

// Any program may start twice: the second is told so.
func TestStartedTwice(t *testing.T) {
	t.Parallel()
	a := newDevice(t, "a", files, rule{})
	_, err := yggsync.Open(yggsync.Config{Dir: a.core, Key: keyOf("a"), Address: addressOf("a")})
	if !errors.Is(err, yggsync.ErrInUse) {
		t.Fatal(err)
	}
	a.off()
	a.on(false)
}

// A database with no Form, and a folder: a file is a value as it is.
func TestFolderAndPlainDatabase(t *testing.T) {
	t.Parallel()
	a := newDevice(t, "a", files, rule{})
	n := sourcetest.Node(t, "b")
	db := newTable()
	db.rows["from db"] = "\x00\x01"
	s, err := kv.Share(n, "notes", db, kv.Options{})
	must(t, err)
	defer s.Close()
	must(t, a.n.Add(n.Address()), n.Add(a.n.Address()))
	a.write("note.txt", "text")
	a.scan()
	sourcetest.Exchange(t, a.n, n)
	if !maps.Equal(db.rows, m{"from db": "\x00\x01", "note.txt": "text"}) || !maps.Equal(a.files(), db.rows) {
		t.Fatal(db.rows, a.files())
	}
	must(t, db.Delete("note.txt"), s.Scan(ctx))
	sourcetest.Exchange(t, a.n, n)
	if !maps.Equal(a.files(), m{"from db": "\x00\x01"}) {
		t.Fatal(a.files())
	}
}
