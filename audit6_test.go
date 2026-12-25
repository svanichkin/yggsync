package yggsync

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

// gives is a bad device's index of one record, another index each time.
func gives(epoch string, r Record, ss ...Seen) func(string, json.RawMessage) (any, error) {
	return func(m string, p json.RawMessage) (any, error) {
		if m != "index" {
			return serves()(m, p)
		}
		r.Seq = 1
		return indexPage{Epoch: epoch, Last: 1, Records: list[Record]{r}, Seen: ss, Keys: keys{r.By: {r.Signer}}}, nil
	}
}

func told(t *testing.T, victim, by *device, answer func(string, json.RawMessage) (any, error)) {
	t.Helper()
	_, s := evil(t, victim, by.Address(), answer)
	if err := s.Pull(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.Close()
	<-s.done
}

// A number of ours at the very top, that we never gave: what is made, changed and
// deleted here goes over all the same.
func TestNumbersSpent(t *testing.T) {
	for _, first := range []string{"a deletion of what is not there", "a change of what is"} {
		t.Run(first, func(t *testing.T) {
			a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
			together(a, b, c)
			a.put("other", "1")
			v := Version{}
			if first != "a deletion of what is not there" {
				a.put("report", "0")
				v = a.collection("c").idx.entries["report"].Version
			}
			mustMeet(t, a, c)
			w := a.collection("c").idx.writer
			r := signedBy("B", Record{Key: "report", Deleted: true, Version: v.join(Version{w: maxNumber})})
			told(t, a, b, gives("e", r))
			settle(t, []*device{a, c})
			for _, data := range []string{"mine", "mine 2"} {
				a.put("report", data)
				mustMeet(t, a, c)
				want(t, c, map[string]string{"report": data, "other": "1"})
				a.restart() // the new writer is in the file
			}
			if a.collection("c").idx.writer == w {
				t.Fatal("the same writer")
			}
			// So of a deletion.
			a.collection("c").idx.begun = true
			w = a.collection("c").idx.writer
			at := a.collection("c").idx.entries["report"].Version.join(Version{w: maxNumber})
			_, s := evil(t, a, b.Address(), gives("e2", signedBy("B", Record{Key: "report", Version: at, Modified: 1})))
			if err := s.Pull(t.Context()); err != nil {
				t.Fatal(err)
			}
			a.del("report")
			settle(t, []*device{a, c})
			want(t, c, map[string]string{"other": "1"})
			checkHistory(t, a)
		})
	}
}

// Of two changes apart, one with a number at the top: what is settled here the
// others take.
func TestNumbersSpentApart(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{Conflict: Newest}), newDevice(t, "B", Options{Conflict: Newest}), newDevice(t, "C", Options{Conflict: Newest})
	if a.Address() > b.Address() {
		a, b = b, a // the lower one settles
	}
	together(a, b, c)
	a.put("x", "1")
	mustMeet(t, a, c)
	w := a.collection("c").idx.writer
	a.collection("c").idx.begun = true
	v := Version{w: maxNumber, "z": 1}
	c.put("x", "2")
	e := a.collection("c").idx.entries["x"]
	e.Version = e.Version.join(Version{"y": 1})
	told(t, a, b, gives("e", signedBy(b.name, Record{Key: "x", Deleted: true, Version: v})))
	if n := a.collection("c").idx.entries["x"].Version[w]; n > maxNumber {
		t.Fatal(n)
	}
	settle(t, []*device{a, c})
	if x, y := a.src.all()["x"], c.src.all()["x"]; x == "" || x != y {
		t.Fatalf("%q, %q", x, y)
	}
}

// Numbers of ours made up, time and again, have the others read our index from its
// start once at the most.
func TestNumbersMadeUp(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	together(a, b, c)
	a.put("x", "1")
	mustMeet(t, a, c)
	a.restart()
	epochs := map[string]bool{}
	for i := range 5 {
		x := a.collection("c").idx
		v := x.entries["x"].Version.join(Version{x.writer: 1<<52 + uint64(i)})
		told(t, a, b, gives(fmt.Sprint("e", i), signedBy("B", Record{Key: "x", Deleted: true, Version: v})))
		epochs[x.epoch] = true
	}
	if len(epochs) != 1 {
		t.Fatal("begun anew", len(epochs), "times")
	}
	a.put("x", "2")
	mustMeet(t, a, c)
	mustMeet(t, a, c)
	want(t, c, map[string]string{"x": "2"})
}

// A bad device says it has an index of ours of a time to come: nobody goes on
// saying so after it, nor one that did before.
func TestEpochToCome(t *testing.T) {
	a, b, c, d := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{}), newDevice(t, "D", Options{})
	together(a, b, c, d)
	a.put("x", "1")
	through := func() {
		t.Helper()
		mustMeet(t, a, d)
		mustMeet(t, d, c)
		mustMeet(t, d, c)
	}
	has := func() cursor { return c.collection("c").idx.seen[c.Address()].Has[a.Address()] }
	through()
	lie := cursor{"9999999999999-X", 1}
	st := Seen{Collection: "c", Device: b.Address(), At: 1 << 50, Has: map[string]cursor{a.Address(): lie}, Signer: keyOf("B").Public().(ed25519.PublicKey)}
	st.Sig, st.Full = ed25519.Sign(keyOf("B"), st.message()), ed25519.Sign(keyOf("B"), st.fullMessage())
	told(t, c, b, gives("e", signedBy("B", Record{Key: "z", Deleted: true, Version: Version{"B": 1}}), st))
	if has() == lie {
		t.Fatal("taken")
	}
	// Taken by the version before.
	own := c.collection("c").idx.seen[c.Address()]
	own.Has[a.Address()] = lie
	c.collection("c").idx.setSeen(c.Address(), own)
	a.put("y", "1")
	through()
	if got, want := has(), a.collection("c").idx; got.Epoch != want.epoch || got.After < want.entries["y"].Seq {
		t.Fatal(got)
	}
	// One whose own clock is far ahead is believed of itself.
	x := a.collection("c").idx
	x.epoch = fmt.Sprintf("%013d-X", time.Now().AddDate(10, 0, 0).UnixMilli())
	mustMeet(t, a, c)
	mustMeet(t, d, c)
	if has().Epoch != x.epoch {
		t.Fatal(has())
	}
}

// Of an item read in the moment of its change, other bytes are no damage.
func TestUnsettledIsNoDamage(t *testing.T) {
	a := newDevice(t, "A", Options{})
	for _, end := range []string{"", Unsettled} {
		a.put("x"+end, "one")
		a.src.mu.Lock()
		it := a.src.items["x"+end]
		it.data = []byte("two")
		a.src.items["x"+end] = it
		a.src.mu.Unlock()
		e := a.collection("c").idx.entries["x"+end]
		e.Stamp += end
		a.src.mu.Lock()
		it.Stamp = e.Stamp
		a.src.items["x"+end] = it
		a.src.mu.Unlock()
		err := a.Verify(t.Context())
		if errors.Is(err, ErrDamaged) != (end == "") {
			t.Fatal(end, err)
		}
		a.src.delete("x" + end)
		a.scan()
	}
}

// Changed twice in a moment, an item has the same Stamp: the second change is seen
// by the next look all the same, and what comes from another device is not put over it.
func TestUnsettledIsReadAgain(t *testing.T) {
	quietly := func(d *device, data string) {
		stamp := "9" + Unsettled
		d.src.mu.Lock()
		it := d.src.items["x"]
		it.data, it.Size, it.Stamp = []byte(data), int64(len(data)), stamp
		d.src.items["x"] = it
		d.src.mu.Unlock()
	}
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	a.put("x", "zero")
	mustMeet(t, a, b)
	quietly(a, "one")
	a.scan()
	entry := func() *entry { return a.collection("c").idx.entries["x"] }
	was := entry().Seq
	a.scan()
	c := a.collection("c")
	c.mu.Lock()
	lines := c.idx.lines
	err := a.lookLocked(t.Context(), c, "x", false)
	noted := c.idx.lines - lines
	c.unlock()
	if err != nil || entry().Seq != was || noted != 0 {
		t.Fatal("the same bytes are told of, or written down, anew: ", err, noted)
	}
	quietly(a, "two")
	a.scan()
	if entry().Seq == was {
		t.Fatal("the second change is not seen")
	}
	// And with no Scan in between.
	mustMeet(t, a, b)
	quietly(a, "one")
	a.scan()
	mustMeet(t, a, b)
	quietly(a, "two")
	b.put("x", "six")
	mustMeet(t, a, b)
	mustMeet(t, a, b)
	for _, d := range []*device{a, b} {
		all := strings.Join(slices.Collect(maps.Values(d.src.all())), " ")
		if !strings.Contains(all, "two") || !strings.Contains(all, "six") {
			t.Fatal(d.name, all)
		}
	}
}
