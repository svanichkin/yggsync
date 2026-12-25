package cases

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/svanichkin/yggsync/folder"
)

// did is what the journal says of the notes, in order: "changed x by a", with
// "from" for what came from another device.
func (d *device) did(names m) (out []string) {
	d.t.Helper()
	for e, err := range d.n.History() {
		must(d.t, err)
		if e.Change.Collection != "notes" {
			continue
		}
		s := e.What + " " + strings.TrimSuffix(e.Change.Key, ".md") + " by " + names[e.Change.By]
		if e.Change.Deleted {
			s = "deleted, " + s
		}
		if e.Peer != "" {
			s += " from " + names[e.Peer]
		}
		out = append(out, s)
	}
	return out
}

// What was done, by whom, and through whom it came, is in the journal of each.
func TestJournalTells(t *testing.T) {
	pairs(t, rule{}, func(t *testing.T, a, c *device) {
		b := newDevice(t, "middle", files, rule{})
		know(t, a, b, c)
		names := m{a.n.Address(): "a", b.n.Address(): "b", c.n.Address(): "c"}
		a.put("x", "1")
		meet(a, b)
		meet(b, c)
		c.put("x", "2")
		c.scan()
		c.del("x")
		meet(b, c)
		meet(a, b)
		for d, want := range map[*device][]string{
			a: {"changed x by a", "deleted, taken x by c from b"},
			b: {"taken x by a from a", "deleted, taken x by c from c"},
			c: {"taken x by a from b", "changed x by c", "deleted, changed x by c"},
		} {
			if got := d.did(names); !slices.Equal(got, want) {
				t.Fatalf("%s: %q, not %q", names[d.n.Address()], got, want)
			}
		}
		// Renamed, it is there under the one name and gone under the other.
		a.put("y", "1")
		a.scan()
		a.rename("y", "z")
		a.scan()
		got := a.did(names)[3:]
		slices.Sort(got)
		if !slices.Equal(got, []string{"changed z by a", "deleted, changed y by a"}) {
			t.Fatal(got)
		}
	})
}

// A conflict settled is in the journals too, with who settled it.
func TestJournalTellsOfConflict(t *testing.T) {
	pairs(t, rule{conflict: folder.KeepBoth}, func(t *testing.T, a, b *device) {
		names := m{a.n.Address(): "a", b.n.Address(): "b"}
		conflicts["made on both"](a, b)
		settle(a, b)
		settled := 0
		for _, d := range []*device{a, b} {
			for _, s := range d.did(names) {
				if strings.HasPrefix(s, "settled x by ") {
					settled++
				}
			}
		}
		if settled != 1 {
			t.Fatal(settled, a.did(names), b.did(names))
		}
	})
}

// Whatever is done to the journal's file, it shows: to the device itself when
// it starts, or by what the others remember. And the notes are synced on.
func TestJournalTampered(t *testing.T) {
	t.Parallel()
	lines := func(f func(l [][]byte) [][]byte) func(*testing.T, []byte) []byte {
		return func(_ *testing.T, b []byte) []byte { return bytes.Join(f(bytes.SplitAfter(b, []byte("\n"))), nil) }
	}
	for name, tamper := range map[string]func(*testing.T, []byte) []byte{
		"a key changed":       func(_ *testing.T, b []byte) []byte { return bytes.Replace(b, []byte("n3.md"), []byte("n9.md"), 1) },
		"one byte changed":    func(_ *testing.T, b []byte) []byte { b[len(b)/2] ^= 1; return b },
		"an entry taken out":  lines(func(l [][]byte) [][]byte { return slices.Delete(l, 3, 4) }),
		"two entries swapped": lines(func(l [][]byte) [][]byte { l[3], l[4] = l[4], l[3]; return l }),
		"an entry twice":      lines(func(l [][]byte) [][]byte { return slices.Insert(l, 4, l[3]) }),
		"the last taken out":  lines(func(l [][]byte) [][]byte { return l[:len(l)-2] }),
		"the end cut off":     lines(func(l [][]byte) [][]byte { return l[:3] }),
		"all taken out":       func(*testing.T, []byte) []byte { return nil },
		"another device's": func(t *testing.T, _ []byte) []byte {
			o := newDevice(t, "other", files, rule{})
			for i := range 9 {
				o.put(fmt.Sprint("n", i), "1")
				o.scan()
			}
			return get(os.ReadFile(filepath.Join(o.core, "journal.jsonl")))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, b := twoFolders(t, rule{})
			all := m{}
			for i := range 8 {
				all[fmt.Sprint("n", i)] = "1"
				a.put(fmt.Sprint("n", i), "1")
				a.scan()
			}
			want(t, all, a, b)
			a.off()
			p := filepath.Join(a.core, "journal.jsonl")
			was := get(os.ReadFile(p))
			now := tamper(t, bytes.Clone(was))
			if bytes.Equal(was, now) {
				t.Fatal("nothing was done to it")
			}
			must(t, os.WriteFile(p, now, 0o600))
			a.n = nodeTelling(t, a, a.errs)
			must(t, a.share(false))
			a.put("after", "1")
			all["after"] = "1"
			want(t, all, a, b)
			said := fmt.Sprint(a.errs.all)
			if !strings.Contains(said, "journal") {
				t.Fatal("it does not show: ", said)
			}
		})
	}
}

// The last line cut short is the power gone, not a hand in it; and one left as
// it is raises no alarm.
func TestJournalWhole(t *testing.T) {
	t.Parallel()
	a, b := twoFolders(t, rule{})
	a.put("x", "1")
	settle(a, b)
	for _, add := range []string{"", `{"event":{"n":`} {
		a.off()
		f, err := os.OpenFile(filepath.Join(a.core, "journal.jsonl"), os.O_APPEND|os.O_WRONLY, 0)
		must(t, err)
		_, err = f.WriteString(add)
		must(t, err, f.Close())
		a.n = nodeTelling(t, a, a.errs)
		must(t, a.share(false))
		a.put("x", "2"+add)
		want(t, m{"x": "2" + add}, a, b)
		if len(a.errs.all) != 0 {
			t.Fatal(a.errs.all)
		}
	}
}
