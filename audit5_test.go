package yggsync

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/internal/disk"
)

// evil is a device of ours that turned bad: it says to victim what it likes.
func evil(t *testing.T, victim *device, from string, answer func(method string, params json.RawMessage) (any, error)) (*rpc, *Session) {
	t.Helper()
	x, y := net.Pipe()
	r := newRPC(y)
	r.handle = func(_ context.Context, m string, p json.RawMessage) (any, error) { return answer(m, p) }
	s := victim.Connect(t.Context(), x, from)
	go func() { _ = r.run(t.Context()) }()
	return r, s
}

func silent(string, json.RawMessage) (any, error) { return nil, errGone }

func signedBy(name string, r Record) Record {
	k := keyOf(name)
	p := k.Public().(ed25519.PublicKey)
	if r.By == "" {
		r.By = AddressOf(p)
	}
	r.Signer = p
	r.Sig = ed25519.Sign(k, r.change("c").message())
	return r
}

// serves is an index of these records, one on each page.
func serves(rs ...Record) func(string, json.RawMessage) (any, error) {
	return func(m string, p json.RawMessage) (any, error) {
		switch m {
		case "hello":
			return helloMsg{Proto: protocol, Collections: []string{"c"}}, nil
		case "index":
			var q indexAsk
			_ = json.Unmarshal(p, &q)
			if int(q.After) >= len(rs) {
				return indexPage{Epoch: "e", Last: q.After}, nil
			}
			r := rs[q.After]
			r.Seq = q.After + 1
			return indexPage{Epoch: "e", Last: r.Seq, More: int(r.Seq) < len(rs), Records: list[Record]{r}, Keys: keys{r.By: {r.Signer}}}, nil
		}
		return nil, errGone
	}
}

// Records no device could make are passed over: what comes after them is taken, and
// nobody else gets them.
func TestMalformedPassedOver(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	together(a, b, c)
	many := Version{}
	for i := range 6000 {
		many[fmt.Sprintf("%0100d", i)] = 1
	}
	_, s := evil(t, a, b.Address(), serves(
		signedBy("B", Record{Key: "p1", Deleted: true, Version: Version{strings.Repeat("x", 5<<20): 1}}),
		signedBy("B", Record{Key: "p2", Deleted: true, Version: many}),
		signedBy("B", Record{Key: "p3", Deleted: true, Version: Version{strings.Repeat("x", maxWriter+1): 1}}),
		signedBy("B", Record{Key: strings.Repeat("k", 1<<20), Deleted: true, Version: Version{"B": 1}}),
		signedBy("B", Record{Key: "good", Deleted: true, Version: Version{"B": 1}}),
	))
	if err := s.Pull(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.Close()
	<-s.done
	x := a.collection("c").idx
	if x.entries["good"] == nil || len(x.entries) != 1 || len(x.lacks) != 0 {
		t.Fatal(len(x.entries), len(x.lacks))
	}
	a.put("honest", "1")
	mustMeet(t, a, c)
	want(t, c, map[string]string{"honest": "1"})
}

// An index that has such records from a version that took them does not stop the
// others either.
func TestLongPages(t *testing.T) {
	a, c := newDevice(t, "A", Options{}), newDevice(t, "C", Options{})
	together(a, c)
	in := a.collection("c")
	in.mu.Lock()
	for i := range 4 {
		r := signedBy("B", Record{Key: fmt.Sprint("p", i), Deleted: true, Version: Version{strings.Repeat("x", 3<<20): 1}})
		in.idx.set(entry{Record: r}, true)
	}
	in.unlock()
	a.put("honest", "1")
	mustMeet(t, a, c)
	want(t, c, map[string]string{"honest": "1"})
}

func TestLongStatements(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	r, _ := evil(t, a, b.Address(), silent)
	said := func(change func(*Seen)) bool {
		s := Seen{Collection: "c", Device: b.Address(), At: uint64(time.Now().UnixNano()), Has: map[string]cursor{}, Hash: strings.Repeat("0", 64), Signer: b.public()}
		change(&s)
		s.Sig, s.Full = ed25519.Sign(b.key, s.message()), ed25519.Sign(b.key, s.fullMessage())
		if _, err := r.call(t.Context(), "seen", seenMsg{Collection: "c", Seen: list[Seen]{s}}); err != nil {
			t.Fatal(err)
		}
		c := a.collection("c")
		c.mu.Lock()
		defer c.unlock()
		return c.idx.seen[b.Address()].At == s.At
	}
	if !said(func(*Seen) {}) {
		t.Fatal("a right one was not taken")
	}
	long := strings.Repeat("x", 1<<20)
	for what, change := range map[string]func(*Seen){
		"hash":    func(s *Seen) { s.Hash = long },
		"epoch":   func(s *Seen) { s.Has[a.Address()] = cursor{long, 1} },
		"device":  func(s *Seen) { s.Has[long] = cursor{"e", 1} },
		"without": func(s *Seen) { s.Without = []string{long} },
	} {
		if said(change) {
			t.Errorf("%s: taken", what)
		}
	}
	_, s := evil(t, a, b.Address(), func(m string, p json.RawMessage) (any, error) {
		if m == "index" {
			return indexPage{Epoch: long}, nil
		}
		return serves()(m, p)
	})
	if err := s.Pull(t.Context()); err == nil || a.collection("c").idx.cursors[b.Address()].Epoch != "" {
		t.Fatal("the name of an index:", err)
	}
}

// Of the keys told only those are kept that something here is signed with, and
// they are written down once.
func TestKeysTold(t *testing.T) {
	a, b, d := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "D", Options{})
	c := ownKey(t, "own", Options{})
	c.Node.Close()
	c.cfg.Address, c.cfg.Dir = "201::c", t.TempDir()
	c.open()
	together(a, b, c, d)
	r, _ := evil(t, a, b.Address(), silent)
	idle := keys{}
	for i := range 1000 {
		idle[addr(100+i)] = [][]byte{keyOf(fmt.Sprint(i)).Public().(ed25519.PublicKey)}
	}
	if _, err := r.call(t.Context(), "seen", seenMsg{Collection: "c", Keys: idle}); err != nil {
		t.Fatal(err)
	}
	if n := len(a.self.Keys); n != 0 {
		t.Fatal(n, "keys nobody needs")
	}
	// In C's name, with one false key after another: no room is taken from the others.
	var rs []Record
	for i := range 3 * maxKeys {
		rs = append(rs, signedBy(fmt.Sprint("false", i), Record{Key: fmt.Sprint(i), Deleted: true, Version: Version{"x": uint64(i + 1)}, By: c.Address()}))
	}
	_, s := evil(t, a, b.Address(), serves(rs...))
	_ = s.Pull(t.Context())
	if n := len(a.self.Keys[c.Address()]); n != maxKeys {
		t.Fatal(n)
	}
	c.put("honest", "1")
	mustMeet(t, c, d)
	mustMeet(t, d, a)
	if a.src.all()["honest"] != "|1" {
		t.Fatal("C's change did not come through D")
	}
	if !slices.ContainsFunc(events(t, a), func(e Event) bool { return e.Change.Key == "honest" && e.Told }) {
		t.Fatal("not marked as told")
	}
}

func TestKeysToldOnce(t *testing.T) {
	a := newDevice(t, "A", Options{})
	all, writes := keys{}, 0
	var rs []Record
	for i := range 200 {
		r := signedBy(fmt.Sprint(i), Record{Key: fmt.Sprint(i), Deleted: true, Version: Version{"x": 1}, By: addr(100 + i)})
		rs, all[r.By] = append(rs, r), [][]byte{r.Signer}
	}
	was := disk.Sync
	disk.Sync = func(*os.File) error { writes++; return nil }
	defer func() { disk.Sync = was }()
	if err := a.learnAll(addr(1), all, "c", rs, nil); err != nil || len(a.self.Keys) != 200 || writes > 2 {
		t.Fatal(err, len(a.self.Keys), writes)
	}
}

func TestKeysMet(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	r, s := evil(t, a, b.Address(), silent)
	say := func(i int) error {
		_, err := r.call(t.Context(), "hello", helloMsg{Proto: protocol, Key: keyOf(fmt.Sprint(i)).Public().(ed25519.PublicKey)})
		return err
	}
	if err := say(0); err != nil {
		t.Fatal(err)
	}
	if err := say(0); err != nil {
		t.Fatal(err)
	}
	if say(1) == nil {
		t.Fatal("another key in the same session")
	}
	s.Close()
	for i := range 2 * maxMet {
		if err := a.learn(b.Address(), keyOf(fmt.Sprint(i)).Public().(ed25519.PublicKey)); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(a.self.Keys[b.Address()]); n != maxMet || !a.met(b.Address(), keyOf(fmt.Sprint(2*maxMet-1)).Public().(ed25519.PublicKey)) {
		t.Fatal(n, "keys, or the last is not there")
	}
}

// A message takes no many times its length in memory.
func TestListOfNothing(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	r, _ := evil(t, a, b.Address(), silent)
	var peak atomic.Uint64
	stop, stopped := make(chan bool), make(chan bool)
	look := func() uint64 {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapInuse
	}
	runtime.GC()
	before := look()
	go func() {
		defer close(stopped)
		for {
			peak.Store(max(peak.Load(), look()))
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	p := json.RawMessage(`{"collection":"c","seen":[` + strings.Repeat("{},", 2<<20) + `{}]}`)
	_, err := r.call(t.Context(), "seen", p)
	close(stop)
	<-stopped
	if err == nil {
		t.Fatal("taken")
	}
	if grown := int64(peak.Load()) - int64(before); grown > 200<<20 {
		t.Fatalf("%d MB for a message of 6", grown>>20)
	}
}

func TestList(t *testing.T) {
	var l list[Record]
	r := signedBy("A", Record{Key: "x", Version: Version{"A": 1}})
	b, _ := json.Marshal(list[Record]{r, r})
	if err := json.Unmarshal(b, &l); err != nil || len(l) != 2 || l[1].Key != "x" {
		t.Fatal(err, l)
	}
	for in, ok := range map[string]bool{"null": true, "[]": true, "[{}]": false, `"x"`: true, "[1]": false} {
		if err := json.Unmarshal([]byte(in), &l); (err == nil) != ok {
			t.Errorf("%s: %v", in, err)
		}
	}
}

// A frame too long ends the connection before it is read.
func TestLongFrames(t *testing.T) {
	for _, head := range [][]byte{{frameJSON, 0, 0x80, 0, 1}, {frameBytes, 0, 0x10, 0, 1}} {
		x, y := net.Pipe()
		ended := make(chan error, 1)
		go func() { ended <- newRPC(x).run(t.Context()) }()
		_, _ = y.Write(head)
		if err := <-ended; err == nil || !strings.Contains(err.Error(), "too long") {
			t.Fatal(err)
		}
	}
}

// One that asks past the end of the index, again and again, has it begun anew once.
func TestPastTheEnd(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	a.put("x", "1")
	a.restart() // one just begun nobody can be ahead of
	r, _ := evil(t, a, b.Address(), silent)
	epoch := a.collection("c").idx.epoch
	var p indexPage
	if err := r.ask(t.Context(), "index", indexAsk{"c", epoch, 1 << 40}, &p); err != nil || p.Epoch == epoch || len(p.Records) != 1 {
		t.Fatal(err, p.Epoch)
	}
	epoch = p.Epoch
	if err := r.ask(t.Context(), "index", indexAsk{"c", epoch, 1 << 40}, &p); err == nil || a.collection("c").idx.epoch != epoch {
		t.Fatal(err)
	}
}

// Made again elsewhere on a mark that is forgotten here: nothing was restored.
func TestMadeAgainOnForgotten(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	for _, k := range []string{"x", "y", "z"} {
		a.put(k, "1")
	}
	settle(t, []*device{a, b})
	a.del("x")
	a.del("y")
	settle(t, []*device{a, b})
	a.skew = time.Hour
	if err := a.Trim(); err != nil {
		t.Fatal(err)
	}
	a.skew = 0
	if a.collection("c").idx.entries["x"] != nil || b.collection("c").idx.entries["x"] == nil {
		t.Fatal("a was to forget, and b not")
	}
	epoch := a.collection("c").idx.epoch
	b.put("x", "2")
	mustMeet(t, a, b)
	a.restart() // it is in the file too
	b.put("y", "2")
	mustMeet(t, a, b)
	want(t, a, map[string]string{"x": "2", "y": "2", "z": "1"})
	if a.collection("c").idx.epoch != epoch {
		t.Fatal("the index was begun anew")
	}
}

// chooser says beforehand what it takes.
type chooser struct{ *memory }

func (chooser) Takes(it Item) error {
	if it.Size > 1<<20 {
		return ErrRefused
	}
	return nil
}

func TestChooser(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	b.as = func(m *memory) Source { return chooser{m} }
	b.restart()
	a.put("film", noise(10<<20))
	a.put("note", "1")
	if n := mustMeet(t, a, b); n > 1<<20 {
		t.Fatal(n, "bytes went over")
	}
	want(t, b, map[string]string{"note": "1"})
	if n := mustMeet(t, a, b); n > 1<<20 {
		t.Fatal(n, "bytes went over")
	}
}

// Refused after all: what was fetched does not lie about.
func TestRefusedLeavesNothing(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	b.as = func(m *memory) Source { return refusing{m} }
	b.restart()
	a.put("film", noise(3<<20))
	mustMeet(t, a, b)
	if parts, _ := os.ReadDir(filepath.Join(b.cfg.Dir, "tmp")); len(parts) != 0 {
		t.Fatal(parts[0].Name(), "is left")
	}
}

type refusing struct{ *memory }

func (refusing) Put(Item, io.Reader, string) (Item, error) { return Item{}, ErrRefused }

// The journal is not read into memory whole.
func TestJournalRead(t *testing.T) {
	a := newDevice(t, "A", Options{})
	r := signedBy("A", Record{Key: strings.Repeat("k", 4000), Version: Version{"A": 1}, Deleted: true})
	const n = 10_000
	for i := range n {
		if err := a.journal.add(Event{At: 1, What: EventTaken, Seq: uint64(i + 1), Change: *r.change("c")}); err != nil {
			t.Fatal(err)
		}
	}
	fi, _ := os.Stat(a.journal.path)
	most := func(what string, do func()) {
		stop, peak := make(chan bool), make(chan uint64)
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		before := m.HeapInuse
		go func() {
			top := uint64(0)
			for {
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				top = max(top, m.HeapInuse)
				select {
				case <-stop:
					peak <- top
					return
				case <-time.After(time.Millisecond):
				}
			}
		}()
		do()
		close(stop)
		if grown := int64(<-peak) - int64(before); grown > fi.Size()/2 {
			t.Errorf("%s: %d MB for a journal of %d", what, grown>>20, fi.Size()>>20)
		}
	}
	most("Open", func() {
		j, damage, err := openJournal(a.journal.path, a.key)
		if err != nil || damage != nil || j.n != n {
			t.Error(err, damage, j.n)
		}
		_ = j.close()
	})
	most("History", func() {
		seen := 0
		for _, err := range a.History() {
			if err != nil {
				t.Error(err)
			}
			seen++
		}
		if seen != n {
			t.Error(seen)
		}
	})
	most("Trim", func() {
		if err := a.journal.trim(func(e *Event) bool { return e.N < 10 }); err != nil {
			t.Error(err)
		}
	})
	first := uint64(0)
	for e, err := range a.History() {
		if err != nil {
			t.Fatal(err)
		}
		if first == 0 {
			first = e.N
		}
	}
	if first != 10 {
		t.Fatal(first)
	}
}

// Closed to the others on one device: the source is told, on each it comes to.
func TestPrivateGoesOver(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	together(a, b, c)
	a.as = func(m *memory) Source { return closing{m} }
	a.restart()
	a.put("key", "1")
	mustMeet(t, a, b)
	mustMeet(t, b, c)
	if it, ok := c.Item("c", "key"); !ok || !it.Private {
		t.Fatal(it, ok)
	}
	if err := c.Verify(t.Context()); err != nil {
		t.Fatal(err)
	}
}

type closing struct{ *memory }

func (c closing) Stat(key string) (Item, error) {
	it, err := c.memory.Stat(key)
	it.Private = true
	return it, err
}
