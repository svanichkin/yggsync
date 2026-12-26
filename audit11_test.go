package yggsync

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// asking has the earlier of two wait beside, and tells how many conflicts it came to.
func asking() Options {
	return Options{Copy: func(earlier, _ Item) string {
		if strings.HasPrefix(earlier.Key, "waits/") {
			return ""
		}
		return fmt.Sprintf("waits/%.8s", earlier.ID)
	}}
}

func (d *device) answer(data string) {
	d.t.Helper()
	x, _ := d.Item("c", "x")
	var waits Item
	for _, it := range d.Items("c") {
		if strings.HasPrefix(it.Key, "waits/") {
			waits = it
		}
	}
	d.src.write("x", data, d.clock())
	it, err := d.src.Stat("x")
	ok(d.t.(*testing.T), err, d.Answered(d.t.Context(), "c", it, [2]string{x.ID, waits.ID}))
	d.src.delete(waits.Key)
	d.scan()
}

// Two answers to one conflict, given apart, are no conflict; nor is an answer one with a
// side of it, on a device that has not heard of the conflict, whatever the clocks.
func TestAnswered(t *testing.T) {
	for _, skew := range []time.Duration{0, -time.Hour, time.Hour} {
		for _, names := range [][3]string{{"A", "M", "Z"}, {"Z", "M", "A"}, {"M", "Z", "A"}} {
			t.Run(fmt.Sprint(skew, names), func(t *testing.T) {
				a, b, c := newDevice(t, names[0], asking()), newDevice(t, names[1], asking()), newDevice(t, names[2], asking())
				together(a, b, c)
				a.put("x", "one")
				settle(t, []*device{a, c}) // c has one side alone
				b.put("x", "two")
				for range 2 {
					_, err := meet(a, b, 0)
					ok(t, err)
				}
				if len(a.src.all()) != 2 || len(b.src.all()) != 2 {
					t.Fatal(a.src.all(), b.src.all())
				}
				a.skew = skew
				a.answer("A's")
				b.answer("B's")
				_, err := meet(c, b, 0) // it settles "one" with the answer
				ok(t, err)
				settle(t, []*device{a, b, c})
				if all := c.src.all(); len(all) != 1 || all["x"] != "|A's" && all["x"] != "|B's" {
					t.Fatal(all)
				}
				for _, d := range []*device{a, b, c} {
					ok(t, d.Verify(t.Context()))
					if it, _ := d.Item("c", "x"); it.Of[0] == "" || it.Of[0] >= it.Of[1] {
						t.Fatal(it.Of)
					}
					d.restart() // so it is on the disk
					if it, _ := d.Item("c", "x"); it.Of[0] == "" {
						t.Fatal("forgotten")
					}
				}
				// What is changed since is a change as any.
				a.put("x", "three")
				c.put("x", "four")
				settle(t, []*device{a, b, c})
				if len(a.src.all()) != 2 {
					t.Fatal(a.src.all())
				}
			})
		}
	}
}

// Changed after it was put, it is no answer; and one of what is not shared is an error.
func TestAnsweredChanged(t *testing.T) {
	a := newDevice(t, "A", Options{})
	a.put("x", "1")
	it, err := a.src.Stat("x")
	ok(t, err)
	a.src.write("x", "2", a.clock())
	of := [2]string{strings.Repeat("1", 64), strings.Repeat("0", 64)}
	ok(t, a.Answered(t.Context(), "c", it, of))
	if now, _ := a.Item("c", "x"); now.Of != [2]string{} || now.Size != 1 {
		t.Fatal(now)
	}
	if a.Answered(t.Context(), "none", it, of) == nil || a.Shared("none") == nil {
		t.Fatal("not shared")
	}
	ok(t, a.Shared("c"), a.Close())
	if err := a.Answered(t.Context(), "c", it, of); !errors.Is(err, ErrClosed) || !errors.Is(a.Shared("c"), ErrClosed) {
		t.Fatal(err)
	}
}

// What an answer is to is signed, and has to be the IDs of two contents.
func TestAnswerSigned(t *testing.T) {
	a := newDevice(t, "A", Options{})
	a.put("x", "1")
	it, err := a.src.Stat("x")
	ok(t, err, a.Answered(t.Context(), "c", it, [2]string{strings.Repeat("1", 64), strings.Repeat("0", 64)}))
	r := a.collection("c").idx.entries["x"].Record
	ok(t, r.check(a.Node, "c"))
	for _, of := range [][2]string{{}, {r.Of[0], strings.Repeat("2", 64)}, {r.Of[0], ""}, {"", r.Of[1]}, {"x", "y"}} {
		other := r
		if other.Of = of; other.check(a.Node, "c") == nil {
			t.Error(of)
		}
	}
	gone := Record{Key: "x", Version: r.Version, Deleted: true, Of: r.Of}
	if gone.form() == nil {
		t.Error("a deleted one is no answer")
	}
}

// From OnChange and OnError the conflict just settled can be answered: nothing waits for
// the callback.
func TestSettledInCallbacks(t *testing.T) {
	for _, who := range []string{"OnChange", "OnError"} {
		t.Run(who, func(t *testing.T) {
			a, b := newDevice(t, "A", asking()), newDevice(t, "Z", asking())
			if a.Address() > b.Address() {
				a, b = b, a
			}
			together(a, b)
			called := 0
			see := func(key string) {
				if called++; key == "" {
					return
				}
				ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
				defer stop()
				if err := a.Settled(ctx, "c", "x"); err != nil {
					t.Error(key, ": ", err)
				}
			}
			a.put("x", "earlier")
			b.src.write("x", "later", a.clock().Add(time.Minute))
			b.scan()
			if who == "OnChange" {
				a.Node.cfg.OnChange = func(_, key string) { see(key) }
			} else {
				a.Node.cfg.OnError = func(_, key string, _ error) { see(key) }
				a.src.fail = func(key string) error {
					if key != "x" { // as it is put beside, the journal is out of order
						a.journal.mu.Lock()
						a.journal.f.Close()
						a.journal.mu.Unlock()
					}
					return nil
				}
			}
			_, _ = meet(a, b, 0)
			if called == 0 || a.src.all()["x"] != "|later" {
				t.Fatal(called, a.src.all())
			}
		})
	}
}

// Two pairs settle one conflict, not having met, and one of them answers it: the answer
// stays over the side in place at the others, though its clock is behind.
func TestAnsweredElsewhere(t *testing.T) {
	for _, skew := range []time.Duration{0, -time.Hour} {
		for _, names := range [][4]string{{"A", "B", "C", "D"}, {"D", "C", "B", "A"}, {"C", "A", "D", "B"}} {
			var ds []*device
			for _, n := range names {
				ds = append(ds, newDevice(t, n, asking()))
			}
			together(ds...)
			a, b, c, d := ds[0], ds[1], ds[2], ds[3]
			a.put("x", "one")
			settle(t, []*device{a, c})
			b.src.write("x", "two", b.clock().Add(time.Second))
			b.scan()
			settle(t, []*device{b, d})
			settle(t, []*device{a, b})
			settle(t, []*device{c, d})
			a.skew = skew
			a.answer("answer")
			settle(t, []*device{a, c})
			settle(t, ds)
			for _, d := range ds {
				// (What the other pair put beside is for the package that asks to take away.)
				if all := d.src.all(); all["x"] != "|answer" || len(all) > 2 {
					t.Fatal(skew, names, d.name, all)
				}
			}
		}
	}
}
