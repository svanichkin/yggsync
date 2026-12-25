package cases

import (
	"fmt"
	"strings"
	"testing"

	"github.com/svanichkin/yggsync/text"
)

type writer struct {
	*device
	x *text.Text
}

func (w *writer) start() {
	w.t.Helper()
	w.on(false)
	var err error
	w.x, err = text.Share(w.n, "texts", w.db, text.Options{})
	must(w.t, err)
}

func (w *writer) stop() {
	must(w.t, w.x.Close())
	w.off()
}

func (w *writer) doc(name string) *text.Doc { w.t.Helper(); return get(w.x.Open(name)) }

// writers are two devices with text documents, in databases.
func writers(t *testing.T) (a, b *writer) {
	t.Helper()
	var ws []*writer
	for _, name := range []string{"a", "b"} {
		d := &device{t: t, kind: kind(-1), name: name, core: t.TempDir(), db: newTable(), errs: &problems{}}
		w := &writer{d, nil}
		w.start()
		t.Cleanup(func() { _ = w.x.Close(); w.off() })
		ws = append(ws, w)
	}
	know(t, ws[0].device, ws[1].device)
	return ws[0], ws[1]
}

// come has all that was written go both ways.
func come(a, b *writer) {
	a.t.Helper()
	for _, w := range []*writer{a, b} {
		must(w.t, w.doc("d").Flush(), w.n.Scan(ctx, "texts"))
	}
	settle(a.device, b.device)
	for _, w := range []*writer{a, b} { // the others' edits, into what is on the screen
		w.doc("d").Take()
	}
}

func wantText(t *testing.T, want string, a, b *writer) {
	t.Helper()
	come(a, b)
	for _, w := range []*writer{a, b} {
		if got := w.doc("d").String(); got != want {
			t.Fatalf("%s has %q, not %q", w.name, got, want)
		}
	}
}

func TestDocument(t *testing.T) {
	t.Parallel()
	a, b := writers(t)
	must(t, a.doc("d").Set("milk\nbread\n"))
	wantText(t, "milk\nbread\n", a, b)
	// At once, in different places and in one.
	must(t, a.doc("d").Edit(0, 0, "2 "), b.doc("d").Edit(11, 0, "tea\n"), b.doc("d").Edit(4, 0, "!"))
	wantText(t, "2 milk!\nbread\ntea\n", a, b)
	// One deletes what the other writes in: what was written stays.
	must(t, a.doc("d").Edit(8, 6, ""), b.doc("d").Edit(10, 0, "X"))
	wantText(t, "2 milk!\nXtea\n", a, b)
	// One is off, with its program ended.
	b.stop()
	must(t, a.doc("d").Edit(0, 0, "one "))
	b.start()
	must(t, b.doc("d").Edit(b.doc("d").Len(), 0, "two"))
	wantText(t, "one 2 milk!\nXtea\ntwo", a, b)
}

func TestDocumentCutOff(t *testing.T) {
	t.Parallel()
	a, b := writers(t)
	broken := 0
	for i := range 20 {
		must(t, a.doc("d").Edit(0, 0, "a"), b.doc("d").Edit(b.doc("d").Len(), 0, "b"), a.doc("d").Flush(), b.doc("d").Flush())
		n := int64(i * 500)
		cut := [][2]int64{{n, whole}, {whole, n}, {n, n}}[i%3]
		if _, err := talk(a.device, b.device, cut[0], cut[1]); err != nil {
			broken++
		}
	}
	if broken < 5 {
		t.Fatal(broken)
	}
	come(a, b)
	x, y := a.doc("d").String(), b.doc("d").String()
	if x != y || strings.Count(x, "a") != 20 || strings.Count(x, "b") != 20 {
		t.Fatal(x, y)
	}
}

// The database of the documents is lost: they are had back, and the other
// device lost none.
func TestDocumentLost(t *testing.T) {
	t.Parallel()
	a, b := writers(t)
	must(t, a.doc("d").Set("by a"), a.doc("d").Flush(), b.doc("other").Set("by b"), b.doc("other").Flush())
	come(a, b)
	b.stop()
	b.db = newTable()
	b.start()
	wantText(t, "by a", a, b)
	if got := b.doc("other").String(); got != "by b" {
		t.Fatal(got)
	}
	must(t, b.doc("d").Edit(0, 0, "again "))
	wantText(t, "again by a", a, b)
	must(t, a.x.Delete("other"))
	come(a, b)
	if got := fmt.Sprint(get(b.x.Docs())); got != "[d]" {
		t.Fatal(got)
	}
}
