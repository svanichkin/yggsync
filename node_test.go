package yggsync

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func want(t *testing.T, d *device, items map[string]string) {
	t.Helper()
	got := d.src.all()
	same := len(got) == len(items)
	for k, v := range items {
		same = same && got[k] == "|"+v
	}
	if !same {
		t.Fatalf("%s has %v, not %v", d.name, got, items)
	}
}

func mustMeet(t *testing.T, a, b *device) int64 {
	t.Helper()
	n, err := meet(a, b, 0)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func noise(n int) string {
	b := make([]byte, n)
	r := rand.NewChaCha8([32]byte{1})
	_, _ = r.Read(b)
	return string(b)
}

func TestThroughAThird(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	a.put("x", "1")
	mustMeet(t, a, b)
	mustMeet(t, b, c)
	want(t, c, map[string]string{"x": "1"})
	c.del("x")
	mustMeet(t, c, b)
	mustMeet(t, b, a)
	want(t, a, map[string]string{})
}

// A device long away does not bring back what was deleted meanwhile, and
// its own change is not lost to the deletion.
func TestLongAway(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	a.put("x", "1")
	a.put("y", "1")
	mustMeet(t, a, b)
	a.del("x")
	a.del("y")
	a.restart()
	b.put("y", "2")
	mustMeet(t, a, b)
	want(t, a, map[string]string{"y": "2"})
	want(t, b, map[string]string{"y": "2"})
}

func TestNewestLeavesNoCopy(t *testing.T) {
	a, b := newDevice(t, "A", Options{Conflict: Newest}), newDevice(t, "B", Options{Conflict: Newest})
	b.skew = time.Hour
	a.put("token", "old")
	b.put("token", "new")
	mustMeet(t, a, b)
	mustMeet(t, a, b)
	want(t, a, map[string]string{"token": "new"})
	want(t, b, map[string]string{"token": "new"})
}

func TestMergeFromBase(t *testing.T) {
	o := Options{Merge: mergeWords}
	a, b := newDevice(t, "A", o), newDevice(t, "B", o)
	a.put("x", "one two three")
	mustMeet(t, a, b)
	for i := range 20 { // off the network, more changes than are kept
		a.put("x", fmt.Sprint("two three four a", i))
	}
	b.put("x", "one two five")
	mustMeet(t, a, b)
	mustMeet(t, a, b)
	want(t, a, map[string]string{"x": "a19 five four two"})
	want(t, b, map[string]string{"x": "a19 five four two"})
}

// Only the block changed goes over, and a transfer cut goes on where it was.
func TestLittleGoesOver(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	const size = 20 << 20
	data := []byte(noise(size))
	a.put("big", string(data))
	if _, err := meet(a, b, 12<<20); err == nil {
		t.Fatal("the connection was to break")
	}
	if len(b.src.all()) != 0 {
		t.Fatal("half an item was put")
	}
	b.restart()
	if n := mustMeet(t, a, b); n > 11<<20 {
		t.Fatalf("%d bytes to go on with 20 MiB of which over 10 had come", n)
	}
	want(t, b, map[string]string{"big": string(data)})
	data[size/2] ^= 1
	a.put("big", string(data))
	if n := mustMeet(t, a, b); n > 200<<10 {
		t.Fatalf("%d bytes for one changed", n)
	}
	want(t, b, map[string]string{"big": string(data)})
	parts, _ := os.ReadDir(filepath.Join(b.cfg.Dir, "tmp"))
	if len(parts) != 0 {
		t.Fatal("a download done is left in tmp")
	}
}

func TestManyItems(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	many := 10_000
	if testing.Short() {
		many = 1000
	}
	for i := range many {
		a.src.write(fmt.Sprint("item", i), fmt.Sprint(i), a.clock())
	}
	a.scan()
	mustMeet(t, a, b)
	if n := len(b.src.all()); n != many {
		t.Fatal(n)
	}
	mustMeet(t, a, b)
	if n := mustMeet(t, a, b); n > 6000 {
		t.Fatalf("%d bytes with no news", n)
	}
}

// What could not be put is tried again; what can never be is passed over.
func TestFailures(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	full := errors.New("no space")
	b.src.fail = func(key string) error { return map[string]error{"x": full, "con": ErrRefused}[key] }
	a.put("x", "1")
	a.put("con", "1")
	a.put("z", "1")
	if _, err := meet(a, b, 0); !errors.Is(err, full) {
		t.Fatal(err)
	}
	want(t, b, map[string]string{"z": "1"})
	b.src.fail = func(key string) error { return map[string]error{"con": ErrRefused}[key] }
	mustMeet(t, a, b)
	want(t, b, map[string]string{"x": "1", "z": "1"})
	mustMeet(t, a, b)
	want(t, a, map[string]string{"x": "1", "con": "1", "z": "1"}) // not kept is not deleted
}

func TestIndexDamaged(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	for i := range 20 {
		a.put(fmt.Sprint(i), "1")
	}
	mustMeet(t, a, b)
	if err := a.Node.Close(); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(a.cfg.Dir, "index", short("c")+".jsonl")
	data, _ := os.ReadFile(p)
	if err := os.WriteFile(p, data[:len(data)/2], 0o600); err != nil {
		t.Fatal(err)
	}
	a.open()
	a.scan()
	a.put("0", "2")
	settle(t, []*device{a, b})
	if n := len(b.src.all()); n != 20 || b.src.all()["0"] != "|2" {
		t.Fatal(b.src.all())
	}
}

func TestBadRecords(t *testing.T) {
	n := newDevice(t, "N", Options{}).Node
	sign := func(r Record) Record {
		k := keyOf("A")
		r.By = AddressOf(k.Public().(ed25519.PublicKey))
		r.Signer = k.Public().(ed25519.PublicKey)
		r.Sig = ed25519.Sign(k, r.change("c").message())
		return r
	}
	v := Version{"A": 1}
	good := sign(Record{Key: "x", Version: v})
	if err := good.check(n, "c"); err != nil {
		t.Fatal(err)
	}
	for _, r := range []Record{
		{Key: "", Version: v}, {Key: "x"}, {Key: "x", Version: v, Size: 5}, {Key: "x", Version: v, Size: -1},
		{Key: "x", Version: v, Deleted: true, Meta: "m"}, {Key: "x", Version: Version{"A": 1 << 60}},
		{Key: strings.Repeat("x", maxKey+1), Version: v}, {Key: "x", Version: v, Blocks: make([]byte, hashSize)},
	} {
		if r = sign(r); r.check(n, "c") == nil {
			t.Errorf("%+v passed", r)
		}
	}
	forged := []Record{good, good, good, good, good}
	forged[0].Key = "y"
	forged[1].Version = Version{"A": 2}
	forged[2].Deleted = true
	forged[3].Signer = keyOf("B").Public().(ed25519.PublicKey)
	forged[4].By = n.Address() // in another's name
	for _, r := range forged {
		if r.check(n, "c") == nil {
			t.Errorf("%+v passed", r)
		}
	}
	if good.check(n, "another") == nil {
		t.Error("passed in another collection")
	}
}

func events(t *testing.T, d *device) (out []Event) {
	t.Helper()
	for e, err := range d.History() {
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

// The journal tells who made a change and whom it came through.
func TestHistory(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	a.put("x", "1")
	mustMeet(t, a, b)
	mustMeet(t, b, c)
	es := events(t, c)
	if len(es) != 1 || es[0].What != EventTaken || es[0].Peer != b.Address() || es[0].Change.By != a.Address() {
		t.Fatalf("%+v", es)
	}
	c.put("x", "2")
	a.put("x", "3")
	mustMeet(t, a, c)
	if es = events(t, c); es[1].What != EventChanged || es[1].Change.By != c.Address() {
		t.Fatalf("%+v", es)
	}
}

func TestHistoryTampered(t *testing.T) {
	for name, tamper := range map[string]func([][]byte) [][]byte{
		"changed":   func(l [][]byte) [][]byte { l[2] = bytes.Replace(l[2], []byte("k2"), []byte("k9"), 1); return l },
		"taken out": func(l [][]byte) [][]byte { return slices.Delete(l, 2, 3) },
		"swapped":   func(l [][]byte) [][]byte { l[1], l[2] = l[2], l[1]; return l },
	} {
		t.Run(name, func(t *testing.T) {
			a := newDevice(t, "A", Options{})
			for i := range 5 {
				a.put(fmt.Sprint("k", i), "1")
			}
			p := filepath.Join(a.cfg.Dir, "journal.jsonl")
			data, _ := os.ReadFile(p)
			data = bytes.Join(tamper(bytes.SplitAfter(data, []byte("\n"))), nil)
			if err := os.WriteFile(p, data, 0o600); err != nil {
				t.Fatal(err)
			}
			var found error
			for _, err := range a.History() {
				found = err
			}
			if found == nil {
				t.Fatal("not seen")
			}
			told := false
			a.cfg.OnError = func(string, string, error) { told = true }
			a.restart()
			if !told {
				t.Fatal("not told of")
			}
			a.put("more", "1")
			if len(events(t, a)) != 1 {
				t.Fatal("no new journal")
			}
		})
	}
}

// kept is whether the device still has the mark of x deleted, and its
// journal.
func kept(t *testing.T, d *device) bool {
	t.Helper()
	if err := d.Trim(); err != nil {
		t.Fatal(err)
	}
	return d.collection("c").idx.entries["x"] != nil
}

// History is kept for its days, and longer until the last device has it:
// that it has, is known through others too.
func TestTrim(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	together(a, b, c)
	a.put("x", "1")
	mustMeet(t, a, b)
	mustMeet(t, b, c)
	a.del("x")
	a.put("y", "1")
	mustMeet(t, a, b)
	a.skew = 24 * time.Hour
	if !kept(t, a) || len(events(t, a)) != 2 { // C has the first through B
		t.Fatal("forgotten with C away")
	}
	if st := a.Status("c"); len(st) != 2 || st[0].Device != c.Address() || !st[0].Behind || st[1].Behind {
		t.Fatalf("%+v", st)
	}
	mustMeet(t, b, c) // C comes, to B alone
	if !kept(t, a) {
		t.Fatal("forgotten before A was told")
	}
	mustMeet(t, a, b)
	for _, st := range a.Status("c") {
		if st.Behind || st.Last.IsZero() {
			t.Fatalf("%+v", st)
		}
	}
	a.Node.cfg.Keep = 48 * time.Hour
	if !kept(t, a) {
		t.Fatal("forgotten before its days")
	}
	a.Node.cfg.Keep = time.Hour
	if kept(t, a) || len(events(t, a)) != 1 {
		t.Fatal("kept with no one to need it")
	}
	a.restart()
	a.put("z", "1") // its number must not be one given before
	settle(t, []*device{a, b, c})
	want(t, c, map[string]string{"y": "1", "z": "1"})
}

// A device that was in touch and cut off before it had all is waited for.
func TestTrimCutOff(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	a.put("x", "1")
	mustMeet(t, a, b)
	a.del("x")
	b.src.fail = func(string) error { return errors.New("no space") }
	a.put("y", "1")
	_, _ = meet(a, b, 0)
	a.skew = 24 * time.Hour
	if !kept(t, a) {
		t.Fatal("forgotten")
	}
	b.src.fail = nil
	mustMeet(t, a, b)
	if kept(t, a) {
		t.Fatal("kept")
	}
}

// What a device lost with its index it does not say to have.
func TestTrimIndexLost(t *testing.T) {
	t.Run("gone", func(t *testing.T) { testTrimIndexLost(t, os.Remove) })
	t.Run("its end", func(t *testing.T) { // what it says it has, is at the start
		testTrimIndexLost(t, func(p string) error {
			i, err := os.Stat(p)
			return errors.Join(err, os.Truncate(p, i.Size()-10))
		})
	})
}

func testTrimIndexLost(t *testing.T, lose func(index string) error) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	together(a, b, c)
	a.put("x", "1")
	mustMeet(t, a, b)
	mustMeet(t, a, c)
	a.del("x")
	mustMeet(t, a, b)
	if err := b.collection("c").idx.rewrite(); err != nil {
		t.Fatal(err)
	}
	_ = b.Node.Close()
	if err := lose(filepath.Join(b.cfg.Dir, "index", short("c")+".jsonl")); err != nil {
		t.Fatal(err)
	}
	b.open()
	b.scan()
	mustMeet(t, b, c) // C learns nothing of x from it
	mustMeet(t, a, b)
	a.skew = 24 * time.Hour
	if !kept(t, a) {
		t.Fatal("forgotten with x still on C")
	}
	settle(t, []*device{a, b, c})
	want(t, c, map[string]string{})
}

// The others remember where a journal was: one cut short at its end, or
// written anew, shows.
func TestJournalRemembered(t *testing.T) {
	keep := func(string) error { return nil }
	type how struct{ tamper, lose func(string) error }
	short := func(p string) error {
		data, err := os.ReadFile(p)
		l := bytes.SplitAfter(data, []byte("\n"))
		return errors.Join(err, os.WriteFile(p, bytes.Join(l[:2], nil), 0o600))
	}
	for name, h := range map[string]how{
		"cut short": {short, keep}, "cut short, index lost": {short, os.RemoveAll},
		"gone": {os.Remove, keep}, "gone, index lost": {os.Remove, os.RemoveAll},
	} {
		tamper, lose := h.tamper, h.lose
		t.Run(name, func(t *testing.T) {
			a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
			together(a, b)
			for i := range 5 {
				a.put(fmt.Sprint(i), "1")
			}
			mustMeet(t, a, b)
			told := ""
			a.cfg.OnError = func(_, _ string, err error) { told += err.Error() }
			a.restart()
			mustMeet(t, a, b)
			if told != "" {
				t.Fatal(told)
			}
			_ = a.Node.Close()
			if err := errors.Join(tamper(filepath.Join(a.cfg.Dir, "journal.jsonl")), lose(filepath.Join(a.cfg.Dir, "index"))); err != nil {
				t.Fatal(err)
			}
			a.open()
			mustMeet(t, a, b)
			if !strings.Contains(told, "other devices remember") {
				t.Fatalf("told %q", told)
			}
		})
	}
}

// A device taken out holds nothing up.
func TestTrimWithoutLost(t *testing.T) {
	a := newDevice(t, "A", Options{})
	b := newDevice(t, "B", Options{}).Address()
	if err := a.Add(b); err != nil {
		t.Fatal(err)
	}
	a.put("x", "1")
	a.del("x")
	a.skew = time.Hour
	_ = a.Trim()
	if len(events(t, a)) != 2 {
		t.Fatal("forgotten")
	}
	if err := a.Remove(b); err != nil {
		t.Fatal(err)
	}
	_ = a.Trim()
	if len(a.collection("c").idx.entries) != 0 {
		t.Fatal("kept")
	}
}

// An item made again under a key whose deletion its device has forgotten and
// the other has not: it comes there, whichever of the two is to settle.
func TestMadeAgainAfterTrim(t *testing.T) {
	for _, names := range [][2]string{{"A", "B"}, {"B", "A"}} {
		a, b := newDevice(t, names[0], Options{}), newDevice(t, names[1], Options{})
		together(a, b)
		a.put("x", "1")
		mustMeet(t, a, b)
		b.put("x", "2")
		mustMeet(t, a, b)
		a.del("x")
		mustMeet(t, a, b)
		mustMeet(t, a, b)
		a.skew, b.skew = time.Hour, time.Hour
		if kept(t, a) {
			t.Fatal("not forgotten")
		}
		a.put("x", "again")
		settle(t, []*device{a, b})
		want(t, b, map[string]string{"x": "again"})
	}
}
