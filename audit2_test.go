package yggsync

import (
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// What the first look could not read is as old as nobody knows, whenever it
// is read: it never wins over a change that is known. Only one made since does.
func TestFirstLookFails(t *testing.T) {
	no := fs.ErrPermission
	for name, c := range map[string]struct {
		why  func(*device) Source
		then func(*testing.T, *device)
		want string
	}{
		"Stat": {func(d *device) Source { return asked{memory: d.src, n: new(int), stat: func(int) error { return no }} }, nil, "fresh"},
		"Open": {func(d *device) Source { return asked{memory: d.src, n: new(int), open: no} }, nil, "fresh"},
		"ignored": {func(d *device) Source {
			return asked{memory: d.src, n: new(int), stat: func(int) error { return ErrIgnored }}
		}, nil, "fresh"},
		"away in the middle": {func(d *device) Source {
			return asked{memory: d.src, n: new(int), stat: func(i int) error {
				if i > 2 {
					return ErrAway
				}
				return nil
			}}
		}, nil, "fresh"},
		"node opened again": {func(d *device) Source { return asked{memory: d.src, n: new(int), open: no} }, func(t *testing.T, d *device) {
			if err := d.collection("c").idx.rewrite(); err != nil { // in the file written anew too
				t.Fatal(err)
			}
			d.restart()
		}, "fresh"},
		"gone and made again": {func(d *device) Source { return asked{memory: d.src, n: new(int), open: no} }, func(t *testing.T, d *device) {
			it := d.src.items["doc"]
			d.src.delete("doc")
			d.scan()
			d.src.writeLocked(Item{Key: "doc"}, it.data)
		}, "old"},
		"gone, told of, made again": {func(d *device) Source { return asked{memory: d.src, n: new(int), open: no} }, func(t *testing.T, d *device) {
			it := d.src.items["doc"]
			d.src.delete("doc")
			if err := d.Changed(t.Context(), "c", "doc"); err != nil {
				t.Fatal(err)
			}
			d.src.writeLocked(Item{Key: "doc"}, it.data)
		}, "old"},
	} {
		t.Run(name, func(t *testing.T) {
			opts := Options{Conflict: Newest}
			a, b := newDevice(t, "A", opts), newDevice(t, "B", opts)
			b.put("doc", "fresh")
			b.put("new", "earlier")
			a.skew = time.Hour
			a.src.writeLocked(Item{Key: "doc"}, []byte("old"))
			a.src.writeLocked(Item{Key: "zzz"}, []byte("z"))
			a.collection("c").src = c.why(a)
			_ = a.Scan(t.Context(), "c")
			a.collection("c").src = a.src
			if c.then != nil {
				c.then(t, a)
			}
			a.scan()
			a.src.writeLocked(Item{Key: "new"}, []byte("later")) // made after the first look
			if err := a.Changed(t.Context(), "c", "new"); err != nil {
				t.Fatal(err)
			}
			settle(t, []*device{a, b})
			want(t, b, map[string]string{"doc": c.want, "new": "later", "zzz": "z"})
			if n := len(a.collection("c").idx.unread); n != 0 {
				t.Fatal(n, " are unread still")
			}
		})
	}
}

// The second Stat, after the bytes were read, may fail as the first may.
func TestScanSecondStat(t *testing.T) {
	for name, c := range map[string]struct{ stat, scan error }{
		"no access": {fs.ErrPermission, fs.ErrPermission}, "away": {ErrAway, ErrAway}, "gone": {fs.ErrNotExist, nil}, "ignored": {ErrIgnored, nil},
	} {
		t.Run(name, func(t *testing.T) {
			d := newDevice(t, "A", Options{})
			var told []error
			d.Node.cfg.OnError = func(_, _ string, err error) { told = append(told, err) }
			d.src.write("one", "data", d.clock())
			col := d.collection("c")
			col.src = asked{memory: d.src, n: new(int), stat: func(i int) error {
				if i == 2 {
					return c.stat
				}
				return nil
			}}
			if err := d.Scan(t.Context(), "c"); !errors.Is(err, c.scan) {
				t.Fatal(err)
			}
			if (len(told) == 1) != (c.scan == fs.ErrPermission) || col.away.Load() != (c.stat == ErrAway) || len(d.Items("c")) != 0 {
				t.Fatal(told, d.Items("c"))
			}
			d.scan()
			if len(d.Items("c")) != 1 {
				t.Fatal("not found later")
			}
		})
	}
}

type reading struct {
	*memory
	err error
}

type readingContent struct {
	Content
	err error
}

func (c readingContent) ReadAt([]byte, int64) (int, error) { return 0, c.err }
func (r reading) Open(key string) (Content, error) {
	f, err := r.memory.Open(key)
	return readingContent{f, r.err}, err
}

// One that cannot be read is not said to be damaged; one cut short is.
func TestReadFails(t *testing.T) {
	for _, no := range []error{fs.ErrPermission, syscall.EIO, ErrAway, io.EOF} {
		d := newDevice(t, "A", Options{})
		d.put("doc", "data")
		c := d.collection("c")
		c.src = reading{d.src, no}
		short := no == io.EOF
		if err := d.Verify(t.Context()); !errors.Is(err, no) || errors.Is(err, ErrDamaged) != short {
			t.Fatal(no, err)
		}
		if err := d.Mend(t.Context(), 0); err != nil {
			t.Fatal(err)
		}
		if (c.idx.lacks["doc"] == lackDamaged) != short || c.away.Load() != (no == ErrAway) {
			t.Fatal(no, c.idx.lacks)
		}
	}
}

// slow is a source whose calls stop where told, and that knows of one made
// after its end.
type slow struct {
	*memory
	at      string
	entered chan struct{}
	resume  chan struct{}
	once    sync.Once
	mu      sync.Mutex
	over    bool
	late    []string
}

func (s *slow) call(name string) {
	s.mu.Lock()
	if s.over {
		s.late = append(s.late, name)
	}
	s.mu.Unlock()
	if s.at == name {
		s.once.Do(func() { close(s.entered); <-s.resume })
	}
}
func (s *slow) List(ctx context.Context) ([]Item, error) { s.call("List"); return s.memory.List(ctx) }
func (s *slow) Stat(k string) (Item, error)              { s.call("Stat"); return s.memory.Stat(k) }
func (s *slow) Open(k string) (Content, error)           { s.call("Open"); return s.memory.Open(k) }
func (s *slow) Flush() error                             { s.call("Flush"); return nil }
func (s *slow) Put(it Item, r io.Reader, old string) (Item, error) {
	s.call("Put")
	return s.memory.Put(it, r, old)
}

// When Unshare or Close returns, nothing uses the source any more, whatever
// went on.
func TestSourceLeft(t *testing.T) {
	for what, c := range map[string]struct {
		at string
		do func(d, peer *device) error
	}{
		"Verify":  {"Stat", func(d, _ *device) error { return d.Verify(context.Background()) }},
		"Mend":    {"Open", func(d, _ *device) error { return d.Mend(context.Background(), 0) }},
		"Scan":    {"List", func(d, _ *device) error { return d.Scan(context.Background(), "c") }},
		"Changed": {"Stat", func(d, _ *device) error { return d.Changed(context.Background(), "c", "a", "b", "x") }},
		"taken":   {"Put", func(d, p *device) error { _, err := meet(d, p, 0); return err }},
		"given":   {"Open", func(d, p *device) error { _, err := meet(p, d, 0); return err }},
	} {
		for how, end := range map[string]func(*device) error{
			"Unshare": func(d *device) error { return d.Unshare("c") },
			"Close":   func(d *device) error { return d.Node.Close() },
		} {
			t.Run(what+" "+how, func(t *testing.T) {
				d, p := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
				together(d, p)
				d.put("a", "1")
				d.put("b", "2")
				p.put("from the peer", "3")
				d.src.write("x", "4", d.clock())
				var told []error
				var mu sync.Mutex
				d.Node.cfg.OnError = func(_, _ string, err error) { mu.Lock(); told = append(told, err); mu.Unlock() }
				s := &slow{memory: d.src, at: c.at, entered: make(chan struct{}), resume: make(chan struct{})}
				d.collection("c").src = s
				did, ended := make(chan error, 1), make(chan error, 1)
				go func() { did <- c.do(d, p) }()
				<-s.entered
				go func() {
					err := end(d)
					s.mu.Lock()
					s.over = true
					s.mu.Unlock()
					ended <- err
				}()
				eventually(t, "ending", func() bool { return d.collection("c") == nil })
				select {
				case err := <-ended:
					t.Fatal("it did not wait: ", err)
				case <-time.After(20 * time.Millisecond):
				}
				if how == "Unshare" && d.Share("c", newMemory(), Options{}) == nil {
					t.Fatal("shared anew over the one that ends")
				}
				close(s.resume)
				if err := <-ended; err != nil {
					t.Fatal(err)
				}
				select {
				case <-did:
				case <-time.After(10 * time.Second):
					t.Fatal("it goes on for ever")
				}
				s.mu.Lock()
				defer s.mu.Unlock()
				mu.Lock()
				defer mu.Unlock()
				if len(s.late) != 0 || len(told) != 0 {
					t.Fatal("used after the end: ", s.late, told)
				}
				if how == "Unshare" {
					if err := d.Share("c", d.src, Options{}); err != nil {
						t.Fatal(err)
					}
				}
			})
		}
	}
}

// Closed, a Node changes nothing in its folder: another has it by now.
func TestAfterClose(t *testing.T) {
	w := newWeb()
	d := w.device(t, 1)
	if err := d.Add(addr(2)); err != nil {
		t.Fatal(err)
	}
	old := d.Node
	served := make(chan error, 1)
	go func() { served <- old.Serve(context.Background()) }()
	eventually(t, "it listens", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.listeners[addr(1)] != nil
	})
	d.restart()
	if err := <-served; !errors.Is(err, ErrClosed) {
		t.Fatal("Serve: ", err)
	}
	if err := d.Remove(addr(2)); err != nil {
		t.Fatal(err)
	}
	d.put("k", "1")
	d.Node.Close()
	files := func() map[string]string {
		out := map[string]string{}
		_ = filepath.WalkDir(d.cfg.Dir, func(p string, e fs.DirEntry, err error) error {
			if err == nil && !e.IsDir() {
				b, _ := os.ReadFile(p)
				out[p] = string(b)
			}
			return err
		})
		return out
	}
	was := files()
	ctx := t.Context()
	for name, do := range map[string]func() error{
		"Add": func() error { return old.Add(addr(3)) }, "Add known": func() error { return old.Add(addr(2)) },
		"Remove": func() error { return old.Remove(addr(2)) }, "Remove unknown": func() error { return old.Remove(addr(9)) },
		"Share": func() error { return old.Share("other", newMemory(), Options{}) }, "Forget": func() error { return old.Forget("c") },
		"Serve": func() error { return old.Serve(ctx) }, "Sync": func() error { return old.Sync(ctx) },
		"learn": func() error { return old.learn(addr(2), []byte(keyOf("x").Public().(ed25519.PublicKey)), true) },
	} {
		if err := do(); !errors.Is(err, ErrClosed) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if old.Scan(ctx, "c") == nil || old.Changed(ctx, "c", "k") == nil || old.Unshare("c") == nil {
		t.Error("the collection is there still")
	}
	_ = old.Trim()
	_ = old.Verify(ctx)
	_ = old.Mend(ctx, 0)
	x, y := net.Pipe()
	defer y.Close()
	s := old.Connect(ctx, x, addr(2))
	<-s.done
	if s.Pull(ctx) == nil {
		t.Error("a session of a closed node")
	}
	if err := old.Close(); err != nil {
		t.Error("closed again: ", err)
	}
	now := files()
	if len(now) != len(was) {
		t.Error("files made or gone: ", len(was), len(now))
	}
	for p, b := range was {
		if now[p] != b {
			t.Error("changed: ", p)
		}
	}
}

// The history of a collection not shared for a while waits for the devices as
// before, over new openings too; one given up does not.
func TestTrimApart(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	together(a, b)
	left := func(want int) {
		t.Helper()
		if err := a.Trim(); err != nil {
			t.Fatal(err)
		}
		if got := len(events(t, a)); got != want {
			t.Fatalf("%d entries, not %d", got, want)
		}
	}
	a.put("one", "1")
	a.put("two", "2")
	a.put("three", "3")
	a.skew = time.Hour
	left(3)
	if err := a.Unshare("c"); err != nil {
		t.Fatal(err)
	}
	left(3)
	a.Node.Close()
	n, err := Open(a.cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.now, a.Node = a.clock, n
	left(3) // Serve trims before the app shares
	if err := a.Share("c", a.src, a.opts); err != nil {
		t.Fatal(err)
	}
	mustMeet(t, a, b)
	mustMeet(t, a, b)
	if err := a.Unshare("c"); err != nil {
		t.Fatal(err)
	}
	left(1) // B has them; the last one always stays
	// B away again, then given up.
	if err := a.Share("c", a.src, a.opts); err != nil {
		t.Fatal(err)
	}
	a.put("four", "4")
	a.put("five", "5")
	was := len(events(t, a))
	if a.Forget("c") == nil {
		t.Fatal("given up while it is shared")
	}
	if err := a.Unshare("c"); err != nil {
		t.Fatal(err)
	}
	a.skew = 2 * time.Hour
	left(was - 1) // B has the first of these
	index := a.indexPath("c")
	whole, _ := os.ReadFile(index)
	if err := os.WriteFile(index, whole[:len(whole)-5], 0o600); err != nil { // it cannot be told: all is kept
		t.Fatal(err)
	}
	left(was - 1)
	for _, p := range []string{"base", "tmp"} {
		if err := os.WriteFile(filepath.Join(a.cfg.Dir, p, short("c")+"-x"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := a.Forget("c"); err != nil {
			t.Fatal(err)
		}
	}
	if all, _ := filepath.Glob(filepath.Join(a.cfg.Dir, "*", short("c")+"*")); len(all) != 0 {
		t.Fatal(all)
	}
	left(1)
	// Shared again, nothing is lost on either.
	if err := a.Share("c", a.src, a.opts); err != nil {
		t.Fatal(err)
	}
	a.scan()
	settle(t, []*device{a, b})
	want(t, b, map[string]string{"one": "1", "two": "2", "three": "3", "four": "4", "five": "5"})
}

// What is not UTF-8 would spoil the journal: it is refused, the rest goes on.
func TestNotUTF8(t *testing.T) {
	d := newDevice(t, "A", Options{})
	d.src.write("id\xff", "1", d.clock())
	d.src.writeLocked(Item{Key: "meta", Meta: "\xc3"}, []byte("2"))
	d.src.write("good \u2028 \x00", "3", d.clock())
	if err := d.Scan(t.Context(), "c"); !errors.Is(err, ErrRefused) || strings.Count(err.Error(), "cannot be kept") != 2 {
		t.Fatal(err)
	}
	if len(d.Items("c")) != 1 {
		t.Fatal(d.Items("c"))
	}
	if d.Share("name\xff", newMemory(), Options{}) == nil {
		t.Fatal("a name that is not UTF-8")
	}
	if err := d.Verify(t.Context()); err != nil {
		t.Fatal(err)
	}
	d.restart()
	if err := d.Verify(t.Context()); err != nil {
		t.Fatal(err)
	}
	// A Copy that gives such a key puts nothing there.
	opts := Options{Copy: func(Item, Item) string { return "copy\xff" }}
	a, b := newDevice(t, "A", opts), newDevice(t, "B", opts)
	a.put("k", "1")
	b.put("k", "2")
	_, _ = meet(a, b, 0)
	if len(a.src.all()) != 1 || len(b.src.all()) != 1 {
		t.Fatal(a.src.all(), b.src.all())
	}
}
