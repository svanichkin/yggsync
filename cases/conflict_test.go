package cases

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/folder"
	"github.com/svanichkin/yggsync/kv"
)

// waiting are the earlier versions that wait for an answer, by note.
func (d *device) waiting() map[string][]string {
	d.t.Helper()
	out := map[string][]string{}
	if d.kind == base {
		for _, c := range get(d.s.Conflicts()) {
			out[c.Key] = append(out[c.Key], strings.TrimPrefix(string(c.Earlier), row))
		}
		return out
	}
	for _, c := range get(d.f.Conflicts()) {
		id := strings.TrimSuffix(c.Path, ".md")
		out[id] = append(out[id], strings.TrimPrefix(string(get(os.ReadFile(c.Earlier))), head))
	}
	return out
}

// waits is how many; one answered in this very moment has no file any more to be read.
func (d *device) waits() int {
	if d.kind == base {
		return len(get(d.s.Conflicts()))
	}
	return len(get(d.f.Conflicts()))
}

type answer int

const (
	theLater answer = iota
	theEarlier
	both
	own
)

func (a answer) String() string { return [...]string{"later", "earlier", "both", "own"}[a] }

// resolve answers all that waits, through the API.
func (d *device) resolve(a answer) {
	d.t.Helper()
	if d.kind == base {
		for _, c := range get(d.s.Conflicts()) {
			how := []kv.Answer{kv.Later, kv.Earlier, kv.Both, kv.Value([]byte(row + "own"))}[a]
			must(d.t, d.s.Resolve(c, how))
			if err := d.s.Resolve(c, how); !errors.Is(err, fs.ErrNotExist) {
				d.t.Fatal("resolved twice: ", err)
			}
		}
		return
	}
	for _, c := range get(d.f.Conflicts()) {
		if a == own { // of a file, it is a change as any, and then what is in place
			d.write(c.Path, head+"own")
			d.scan()
		}
		how := []folder.Answer{folder.Later, folder.Earlier, folder.Both, folder.Later}[a]
		must(d.t, d.f.Resolve(ctx, c, how))
		if err := d.f.Resolve(ctx, c, how); !errors.Is(err, fs.ErrNotExist) {
			d.t.Fatal("resolved twice: ", err)
		}
	}
}

// conflicts are the ways to come to one at the note x, "A" being the earlier,
// on a, and "B" the later, on b.
var conflicts = map[string]func(a, b *device){
	"changed on both": func(a, b *device) {
		a.put("x", "0")
		settle(a, b)
		a.put("x", "A")
		a.scan()
		later()
		b.put("x", "B")
	},
	"made on both": func(a, b *device) {
		a.put("x", "A")
		a.scan()
		later()
		b.put("x", "B")
	},
	"changed with both off": func(a, b *device) {
		a.put("x", "0")
		settle(a, b)
		a.off()
		b.off()
		a.put("x", "A")
		later()
		b.put("x", "B")
		a.on(false) // the time of a value is when it was found
		later()
		b.on(false)
	},
	"renamed to one name": func(a, b *device) {
		a.put("p", "A")
		a.scan()
		later()
		a.put("q", "B")
		settle(a, b)
		a.rename("p", "x")
		a.scan()
		later()
		b.rename("q", "x")
	},
	"renamed here, made there": func(a, b *device) {
		a.put("p", "A")
		settle(a, b)
		a.rename("p", "x")
		a.scan()
		later()
		b.put("x", "B")
	},
	"changed many times": func(a, b *device) {
		a.put("x", "0")
		settle(a, b)
		for i := range 3 {
			a.put("x", fmt.Sprint(i))
			a.scan()
			b.put("x", fmt.Sprint(-i))
			b.scan()
		}
		a.put("x", "A")
		a.scan()
		later()
		b.put("x", "B")
	},
}

// eachConflict runs f after each of the conflicts, on each pair of devices.
func eachConflict(t *testing.T, r rule, f func(t *testing.T, a, b *device)) {
	t.Parallel()
	for name, make := range conflicts {
		t.Run(name, func(t *testing.T) {
			pairs(t, r, func(t *testing.T, a, b *device) {
				make(a, b)
				settle(a, b)
				f(t, a, b)
			})
		})
	}
}

func TestConflictNewest(t *testing.T) {
	eachConflict(t, rule{}, func(t *testing.T, a, b *device) {
		want(t, m{"x": "B"}, a, b)
		if a.waits()+b.waits() != 0 {
			t.Fatal("something waits")
		}
		if a.kind == files { // the earlier one is to be had back
			found := false
			for _, o := range get(a.f.Old()) {
				found = found || string(get(os.ReadFile(o.File))) == head+"A"
			}
			if !found {
				t.Fatal("the earlier version is nowhere")
			}
		}
	})
}

// wantBoth is x with one version, and the other beside it.
func wantBoth(t *testing.T, x, beside string, a, b *device) {
	t.Helper()
	settle(a, b)
	got := a.notes()
	if !maps.Equal(got, b.notes()) || len(got) != 2 || got["x"] != x {
		t.Fatal(got, b.notes())
	}
	for k, v := range got {
		if k != "x" && (!strings.HasPrefix(k, "x (conflict 20") || v != beside) {
			t.Fatal(got)
		}
	}
}

func TestConflictKeepBoth(t *testing.T) {
	eachConflict(t, rule{conflict: folder.KeepBoth}, func(t *testing.T, a, b *device) {
		wantBoth(t, "B", "A", a, b)
		if a.waits()+b.waits() != 0 {
			t.Fatal("something waits")
		}
	})
}

// The same conflicts, answered through the API, on either device.
func TestConflictAnswered(t *testing.T) {
	t.Parallel()
	for _, how := range []answer{theLater, theEarlier, both, own} {
		for _, here := range []bool{true, false} {
			t.Run(fmt.Sprintf("%v-%v", how, here), func(t *testing.T) {
				eachConflict(t, rule{conflict: folder.Ask}, func(t *testing.T, a, b *device) {
					want(t, m{"x": "B"}, a, b) // the later one is in place at once
					for _, d := range []*device{a, b} {
						if w := d.waiting(); len(w) != 1 || len(w["x"]) != 1 || w["x"][0] != "A" {
							t.Fatal(d.name, w)
						}
					}
					later()
					if here {
						a.resolve(how)
					} else {
						b.resolve(how)
					}
					if how == both {
						wantBoth(t, "B", "A", a, b)
					} else {
						want(t, m{"x": map[answer]string{theLater: "B", theEarlier: "A", own: "own"}[how]}, a, b)
					}
					if a.waits()+b.waits() != 0 {
						t.Fatal("it waits still")
					}
				})
			})
		}
	}
}

// And by a program of the app's own, on one of the devices or on both.
func TestConflictResolver(t *testing.T) {
	t.Parallel()
	join := func(now, earlier string) string { return now + " and " + earlier }
	for _, on := range []string{"a", "b", "both"} {
		t.Run(on, func(t *testing.T) {
			t.Parallel()
			for name, make := range conflicts {
				t.Run(name, func(t *testing.T) {
					pairs(t, rule{conflict: folder.Ask}, func(t *testing.T, a, b *device) {
						for _, d := range []*device{a, b} {
							if on == "both" || on == "a" == (d == a) {
								d.off()
								d.rule.resolver = join
								d.on(false)
							}
						}
						make(a, b)
						_, _ = talk(a, b, whole, whole)
						solved(t, a, b)
						want(t, m{"x": "B and A"}, a, b)
					})
				})
			}
		})
	}
}

// solved is when all is answered: meanwhile what is read may be changed by it,
// and the next connection is to bring it.
func solved(t *testing.T, a, b *device) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		a.scan()
		b.scan()
		_, err := talk(a, b, whole, whole)
		if err == nil && a.waits()+b.waits() == 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatal("it waits still: ", err)
		}
	}
}

// Deleted on one and changed on the other: the change stays, whatever the rule
// and whichever was first, and there is nothing to ask.
func TestDeletedAndChanged(t *testing.T) {
	t.Parallel()
	for _, r := range []folder.Conflict{folder.Newest, folder.Ask, folder.KeepBoth} {
		for _, first := range []bool{true, false} {
			t.Run(fmt.Sprint(r, first), func(t *testing.T) {
				pairs(t, rule{conflict: r}, func(t *testing.T, a, b *device) {
					a.put("x", "0")
					settle(a, b)
					if first {
						a.del("x")
						a.scan()
						later()
					}
					b.put("x", "B")
					b.scan()
					if !first {
						later()
						a.del("x")
					}
					want(t, m{"x": "B"}, a, b)
					if a.waits()+b.waits() != 0 {
						t.Fatal("something waits")
					}
				})
			})
		}
	}
}

// Two devices give two answers, not having met: the one that puts another
// version in place counts over the one that leaves it.
func TestTwoAnswers(t *testing.T) {
	eachConflict(t, rule{conflict: folder.Ask}, func(t *testing.T, a, b *device) {
		later()
		a.resolve(theEarlier)
		b.resolve(theLater)
		want(t, m{"x": "A"}, a, b)
		if a.waits()+b.waits() != 0 {
			t.Fatal("it waits still")
		}
	})
}

// Changed on three apart.
func TestThreeInConflict(t *testing.T) {
	t.Parallel()
	for _, r := range []folder.Conflict{folder.Newest, folder.Ask, folder.KeepBoth} {
		t.Run(fmt.Sprint(r), func(t *testing.T) {
			pairs(t, rule{conflict: r}, func(t *testing.T, a, b *device) {
				c := newDevice(t, "c", files, rule{conflict: r})
				know(t, a, b, c)
				a.put("x", "0")
				settle(a, b, c)
				for _, d := range []*device{a, b, c} {
					d.put("x", "by "+d.name)
					d.scan()
					later()
				}
				settle(a, b, c)
				for _, d := range []*device{a, b, c} {
					got := d.notes()
					if got["x"] != "by c" || !maps.Equal(got, a.notes()) {
						t.Fatal(got)
					}
					seen := map[string]bool{}
					for _, v := range got {
						seen[v] = true
					}
					for _, v := range d.waiting()["x"] {
						seen[v] = true
					}
					if n := len(seen); r == folder.Newest && n != 1 || r != folder.Newest && n != 3 {
						t.Fatal(r, got, d.waiting())
					}
				}
				if r == folder.Ask {
					b.resolve(theLater)
					want(t, m{"x": "by c"}, a, b, c)
					if a.waits()+b.waits()+c.waits() != 0 {
						t.Fatal("it waits still")
					}
				}
			})
		})
	}
}

// Texts changed in different lines are one text; in the same line, a conflict
// as any.
func TestTextLines(t *testing.T) {
	t.Parallel()
	for _, r := range []folder.Conflict{folder.Newest, folder.Ask, folder.KeepBoth} {
		a, b := newDevice(t, "a", files, rule{conflict: r}), newDevice(t, "b", files, rule{conflict: r})
		for _, d := range []*device{a, b} {
			d.off()
			d.more = func(o *folder.Options) { o.Text = nil }
			d.on(false)
		}
		know(t, a, b)
		a.write("n.txt", "1\n2\n3\n4\n5\n")
		settle(a, b)
		a.write("n.txt", "one\n2\n3\n4\n5\n")
		later()
		b.write("n.txt", "1\n2\n3\n4\nfive\n")
		wantFiles(t, m{"n.txt": "one\n2\n3\n4\nfive\n"}, a, b)
		a.write("n.txt", "one\n2\nA\n4\nfive\n")
		later()
		b.write("n.txt", "one\n2\nB\n4\nfive\n")
		settle(a, b)
		got := a.files()
		if !maps.Equal(got, b.files()) || got["n.txt"] != "one\n2\nB\n4\nfive\n" ||
			len(got) != map[bool]int{true: 2, false: 1}[r == folder.KeepBoth] || a.waits() != map[bool]int{true: 1, false: 0}[r == folder.Ask] {
			t.Fatal(r, got, a.waits())
		}
	}
}
