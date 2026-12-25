//go:build darwin || linux

package folder

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/sourcetest"
)

const tag, note = xattrPrefix + "user.tag", xattrPrefix + "user.note"

const simAttr = tag

func (d *device) setAttr(p, k, v string) {
	d.t.Helper()
	h := must2(os.Open(d.path(p)))
	defer h.Close()
	if err := writeAttr(h, k, []byte(v)); err != nil {
		d.t.Skip("the disk keeps no attributes: ", err)
	}
}

func (d *device) unsetAttr(p, k string) {
	d.t.Helper()
	h := must2(os.Open(d.path(p)))
	defer h.Close()
	must(d.t, removeAttr(h, k))
}

func (d *device) attrsOn(p string) map[string]string {
	d.t.Helper()
	h, err := os.Open(d.path(p))
	must(d.t, err)
	defer h.Close()
	out := map[string]string{}
	for k, v := range must2(readAttrs(h)) {
		out[k] = string(v)
	}
	return out
}

func sameAttrs(t *testing.T, p string, want map[string]string, all ...*device) {
	t.Helper()
	for _, d := range all {
		if got := d.attrsOn(p); !maps.Equal(got, want) {
			t.Fatalf("%s: %s has %v, not %v", d.name, p, got, want)
		}
	}
}

func TestAttrs(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("f", "f")
	must(t, os.Mkdir(a.path("d"), 0o777))
	a.setAttr("f", tag, "red")
	a.setAttr("f", note, "")
	a.setAttr("d", tag, "blue")
	meet(t, a, b)
	sameAttrs(t, "f", map[string]string{tag: "red", note: ""}, a, b)
	sameAttrs(t, "d", map[string]string{tag: "blue"}, a, b)

	// A tag here and the content there are no conflict, nor two attributes.
	a.setAttr("f", tag, "green")
	b.write("f", "changed")
	b.setAttr("f", note, "n")
	meet(t, a, b)
	sameAttrs(t, "f", map[string]string{tag: "green", note: "n"}, a, b)
	same(t, map[string]string{"f": "changed", "d/": ""}, a, b)
	if old := must2(b.Old()); len(old) != 0 {
		t.Fatal(old)
	}

	a.unsetAttr("f", tag)
	b.unsetAttr("f", note)
	meet(t, a, b)
	sameAttrs(t, "f", map[string]string{}, a, b)

	b.setAttr("f", tag, "again")
	must(t, os.Rename(b.path("f"), b.path("g")))
	meet(t, a, b)
	sameAttrs(t, "g", map[string]string{tag: "again"}, a, b)
}

// Setting attributes is not a change of content: nothing is read again.
func TestAttrsQuiet(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("f", "f")
	meet(t, a, b)
	time.Sleep(2 * timeStep) // one changed just now is read once more
	meet(t, a, b)
	x, _ := b.n.Item("docs", "f")
	a.setAttr("f", tag, "red")
	meet(t, a, b)
	meet(t, a, b)
	if y, _ := b.n.Item("docs", "f"); x != y {
		t.Fatal(x, y)
	}
}

// Attributes of another system go through this one.
func TestAttrsForeign(t *testing.T) {
	t.Parallel()
	all := devices(t, Options{}, "a", "b", "c")
	a, b, c := all[0], all[1], all[2]
	b = b.again(Options{Attrs: func(string) bool { return false }}) // as another system
	a.write("f", "f")
	a.setAttr("f", tag, "red")
	meet(t, a, b)
	sameAttrs(t, "f", map[string]string{}, b)
	b = b.again(Options{Attrs: func(string) bool { return false }})
	b.write("f", "by b")
	meet(t, b, c)
	sameAttrs(t, "f", map[string]string{tag: "red"}, c)
	c.setAttr("f", tag, "blue")
	meet(t, b, c)
	meet(t, a, b)
	sameAttrs(t, "f", map[string]string{tag: "blue"}, a)
	if a.read("f") != "by b" {
		t.Fatal(a.read("f"))
	}

	// With the state lost they are asked for again, not deleted.
	must(t, b.Close())
	must(t, b.n.Close())
	must(t, os.Remove(b.path(stateFile)))
	b = open(t, "b", b.core, b.dir, Options{Attrs: func(string) bool { return false }})
	meet(t, a, b)
	sameAttrs(t, "f", map[string]string{tag: "blue"}, a)
	if len(b.state.Held["f"]) != 1 {
		t.Fatal(b.state.Held)
	}
	must(t, os.Remove(b.path("f")))
	meet(t, a, b)
	if len(b.state.Held) != 0 || len(a.all()) != 0 {
		t.Fatal(b.state.Held, a.all())
	}
}

func TestAttrsEarly(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	at := attrs{b.Folder}
	rec := encode(map[string][]byte{tag: []byte("red"), "win:x": []byte("y")})
	a.write("f", "f")
	it, err := at.set("f", must2(decode(rec)), "")
	must(t, err)
	if got := must2(at.Stat("f")); got.Stamp != it.Stamp {
		t.Fatal(got, it)
	}
	must(t, b.flush())
	b = b.again(Options{})
	must(t, a.Scan(ctx))
	sourcetest.Exchange(t, a.n, b.n)
	if got := b.attrsOn("f"); got[tag] != "red" {
		t.Fatal(got)
	}
	if got := must2(attrs{b.Folder}.Stat("f")); got.Stamp != it.Stamp {
		t.Fatal("the record changed when the file came")
	}
}

func TestLocked(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "darwin" {
		t.Skip()
	}
	a, b := two(t, Options{})
	a.write("f", "f")
	a.write("g", "g")
	a.setAttr("f", attrLocked, "")
	a.setAttr("g", attrLocked, "")
	a.setAttr("f", attrHidden, "")
	t.Cleanup(func() { removeLocks(a, b) })
	meet(t, a, b)
	sameAttrs(t, "f", map[string]string{attrLocked: "", attrHidden: ""}, a, b)
	a.unsetAttr("f", attrLocked)
	a.write("f", "changed")
	a.setAttr("f", attrLocked, "")
	a.unsetAttr("g", attrLocked)
	must(t, os.Remove(a.path("g")))
	meet(t, a, b)
	meet(t, a, b)
	same(t, map[string]string{"f": "changed"}, a, b)
	sameAttrs(t, "f", map[string]string{attrLocked: "", attrHidden: ""}, a, b)
}

func removeLocks(all ...*device) {
	for _, d := range all {
		r, err := os.OpenRoot(d.dir)
		if err != nil {
			continue
		}
		removeAll(r, oldDir)
		for k := range d.all() {
			unlock(r, strings.TrimSuffix(k, "/"))
		}
		r.Close()
	}
}

func TestAttrsUnstorable(t *testing.T) {
	t.Parallel()
	a, b := two(t, Options{})
	a.write("f", "f")
	name := xattrPrefix + "user." + strings.Repeat("x", 300) // longer than a system takes
	_, err := attrs{a.Folder}.set("f", map[string][]byte{name: []byte("v"), tag: []byte("t")}, "")
	must(t, err)
	meet(t, a, b)
	meet(t, a, b)
	x, y := must2(attrs{a.Folder}.Stat("f")), must2(attrs{b.Folder}.Stat("f"))
	if x.Stamp != y.Stamp || len(b.state.Held["f"]) != 1 {
		t.Fatal(x, y, b.state.Held)
	}
}

func TestMergeAttrs(t *testing.T) {
	t.Parallel()
	m := func(kv ...string) []byte {
		out := map[string][]byte{}
		for i := 0; i < len(kv); i += 2 {
			out[kv[i]] = []byte(kv[i+1])
		}
		return encode(out)
	}
	for _, c := range [][4][]byte{
		{m("a", "1", "b", "1"), m("a", "2", "b", "1"), m("a", "1", "b", "2"), m("a", "2", "b", "2")},
		{m("a", "1"), m("a", "2"), m("a", "3"), m("a", "3")},
		{m("a", "1", "b", "1"), m("b", "1"), m("a", "1"), m()},
		{nil, m("a", "1", "c", "1"), m("a", "2", "b", "1"), m("a", "2", "b", "1", "c", "1")},
		{m("a", "1"), m("a", "2"), m(), m()},
	} {
		if got, err := mergeAttrs("", c[0], c[1], c[2]); err != nil || string(got) != string(c[3]) {
			t.Errorf("%s: %s, %v", c, got, err)
		}
	}
	if _, err := mergeAttrs("", nil, []byte("x"), m()); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Error(err)
	}
}

// Attributes a system does not keep are neither lost nor sent round for ever;
// not after a new name given there either.
func TestAttrsForeignQuiet(t *testing.T) {
	t.Parallel()
	all := devices(t, Options{}, "a", "b", "c")
	a, b, c := all[0], all[1], all[2]
	foreign := Options{Attrs: func(string) bool { return false }}
	b = b.again(foreign)
	a.write("d/f", "f")
	a.setAttr("d/f", tag, "red")
	a.setAttr("d", tag, "blue")
	round := func() {
		meet(t, a, b)
		meet(t, b, c)
		meet(t, a, c)
	}
	round()
	round()
	seqs := func() (out []string) {
		for _, d := range []*device{a, b, c} {
			n := 0
			for _, err := range d.n.History() {
				must(t, err)
				n++
			}
			out = append(out, fmt.Sprint(d.name, n))
		}
		return out
	}
	was := seqs()
	for range 3 {
		round()
		b = b.again(foreign)
	}
	if now := seqs(); !slices.Equal(was, now) {
		t.Fatal("it goes on being synced: ", was, now)
	}
	must(t, os.Rename(b.path("d"), b.path("e")))
	must(t, os.Rename(b.path("e/f"), b.path("e/g")))
	round()
	round()
	sameAttrs(t, "e/g", map[string]string{tag: "red"}, a, c)
	sameAttrs(t, "e", map[string]string{tag: "blue"}, a, c)
	same(t, map[string]string{"e/": "", "e/g": "f"}, a, b, c)
	must(t, os.RemoveAll(b.path("e")))
	round()
	b.scan()
	if len(b.state.Held)+len(b.state.Files) != 0 {
		t.Fatal(b.state)
	}
}

// The system shows another value than was written: that is no change; one set
// here since is.
func TestAttrsAltered(t *testing.T) {
	t.Parallel()
	a := devices(t, Options{}, "a")[0]
	a.write("f", "f")
	a.setAttr("f", tag, "shown")
	a.mu.Lock()
	a.hold("f", tag, held{Value: []byte("true"), Has: true, Seen: []byte("shown")})
	a.mu.Unlock()
	record := func() string {
		b, _, err := attrs{a.Folder}.look("f")
		must(t, err)
		return string(must2(decode(b))[tag])
	}
	if got := record(); got != "true" {
		t.Fatal(got)
	}
	a.setAttr("f", tag, "new")
	if got := record(); got != "new" {
		t.Fatal(got)
	}
}
