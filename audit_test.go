package yggsync

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/internal/disk"
)

// asked is a source whose Stat and Open fail as told.
type asked struct {
	*memory
	stat func(nth int) error // nth since open was set, from 1
	open error
	n    *int
}

func (a asked) Stat(key string) (Item, error) {
	*a.n++
	if a.stat != nil {
		if err := a.stat(*a.n); err != nil {
			return Item{}, err
		}
	}
	return a.memory.Stat(key)
}

func (a asked) Open(key string) (Content, error) {
	if a.open != nil {
		return nil, a.open
	}
	return a.memory.Open(key)
}

// Whether an item is whole may be impossible to tell: that is an error, with
// its name, and one known as damaged stays so until it is read or replaced.
func TestCannotCheck(t *testing.T) {
	no := fs.ErrPermission
	second := func(err error) func(int) error {
		return func(nth int) error {
			if nth == 2 {
				return err
			}
			return nil
		}
	}
	always := func(err error) func(int) error { return func(int) error { return err } }
	for name, c := range map[string]struct {
		src  asked
		want error // of Verify, for an item damaged
		away bool
		read bool // a whole one is read first, and known as such
	}{
		"Stat":              {asked{stat: always(no)}, no, false, false},
		"Open":              {asked{open: no}, no, false, false},
		"Stat after it":     {asked{stat: second(no)}, no, false, true},
		"away":              {asked{stat: always(ErrAway)}, ErrAway, true, false},
		"away after it":     {asked{stat: second(ErrAway)}, ErrAway, true, true},
		"deleted":           {asked{stat: always(fs.ErrNotExist)}, nil, false, false},
		"deleted after it":  {asked{stat: second(fs.ErrNotExist)}, nil, false, true},
		"ignored by now":    {asked{stat: always(ErrIgnored)}, nil, false, false},
		"not to be kept":    {asked{stat: always(ErrRefused)}, nil, false, false},
		"there, not opened": {asked{open: fs.ErrNotExist}, fs.ErrNotExist, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			d := newDevice(t, "A", Options{})
			d.put("doc", "data")
			col := d.collection("c")
			with := func() {
				c.src.memory, c.src.n = d.src, new(int)
				col.src = c.src
			}
			verify := func(want error) {
				t.Helper()
				with()
				err := d.Verify(t.Context())
				if !errors.Is(err, want) || errors.Is(err, ErrDamaged) || want != nil && !strings.HasPrefix(err.Error(), "c: ") {
					t.Fatal("Verify: ", err)
				}
				if want != nil && !c.away && !strings.Contains(err.Error(), "c: doc: ") {
					t.Fatal("which one: ", err)
				}
			}
			if c.read {
				verify(nil)
			} else {
				verify(c.want)
			}
			d.src.damage("doc")
			verify(c.want)
			col.src = d.src
			if err := d.Verify(t.Context()); !errors.Is(err, ErrDamaged) {
				t.Fatal(err)
			}
			var told []error
			d.cfg.OnError = func(_, _ string, err error) { told = append(told, err) }
			d.Node.cfg.OnError = d.cfg.OnError
			mend := func(marked bool) {
				t.Helper()
				if err := d.Mend(t.Context(), 0); err != nil {
					t.Fatal(err)
				}
				if got := col.idx.lacks["doc"] == lackDamaged; got != marked {
					t.Fatal("marked as damaged: ", got)
				}
			}
			mend(true)
			with()
			told = nil
			mend(true)
			if !c.away && (len(told) > 0) != (c.want != nil) || c.away != col.away.Load() {
				t.Fatal(told, col.away.Load())
			}
			d.restart() // the mark is on the disk
			col = d.collection("c")
			mend(true)
			d.src.damage("doc") // the same bit: it is whole again
			mend(false)
		})
	}
}

// One damaged and written anew is no more damaged.
func TestDamagedReplaced(t *testing.T) {
	d := newDevice(t, "A", Options{})
	d.put("doc", "data")
	d.src.damage("doc")
	if err := d.Mend(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	d.put("doc", "other")
	if len(d.collection("c").idx.lacks) != 0 {
		t.Fatal("still marked")
	}
	if err := d.Verify(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// free has every notice ask the node all it can be asked, and change something.
func free(t *testing.T, d *device) (told func() int) {
	var mu sync.Mutex
	n := 0
	ask := func(name string) {
		done := make(chan struct{})
		go func() {
			d.Items(name)
			d.Item(name, "doc")
			d.Status(name)
			d.Copies(name, "doc")
			d.Waiting(name)
			_ = d.Add(addr(77))
			_ = d.Remove(addr(77))
			_ = d.Changed(context.Background(), "none")
			_ = d.Trim()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the node is blocked while it tells")
		}
		mu.Lock()
		n++
		mu.Unlock()
	}
	d.cfg.OnError = func(name, _ string, _ error) { ask(name) }
	d.cfg.OnChange = func(name, _ string) { ask(name) }
	d.Node.cfg.OnError, d.Node.cfg.OnChange = d.cfg.OnError, d.cfg.OnChange
	return func() int { mu.Lock(); defer mu.Unlock(); return n }
}

// The app may ask the node anything as it is told, wherever that comes from.
func TestToldFree(t *testing.T) {
	no := fs.ErrPermission
	t.Run("Changed and Scan", func(t *testing.T) {
		d := newDevice(t, "A", Options{})
		told := free(t, d)
		d.put("doc", "data")
		d.src.rule = func(string) error { return no }
		if err := d.Changed(t.Context(), "c", "doc", "other"); !errors.Is(err, no) || told() != 2 {
			t.Fatal(err, told())
		}
		if err := d.Scan(t.Context(), "c"); !errors.Is(err, no) || told() != 3 {
			t.Fatal(err, told())
		}
		d.src.noList = no
		if err := d.Scan(t.Context(), "c"); !errors.Is(err, no) || told() != 4 {
			t.Fatal(err, told())
		}
	})
	t.Run("Share", func(t *testing.T) {
		a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
		a.put("doc", "data")
		mustMeet(t, a, b)
		if err := a.Node.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(a.cfg.Dir, "journal.jsonl")); err != nil {
			t.Fatal(err)
		}
		told := free(t, a) // of the node closed: Share comes before a.Node is set
		var early bool
		ask := a.cfg.OnError
		a.cfg.OnError = func(name, key string, err error) {
			early = true
			ask(name, key, err)
		}
		n, err := Open(a.cfg)
		if err != nil {
			t.Fatal(err)
		}
		a.Node = n
		if err := n.Share("c", a.src, Options{}); err != nil {
			t.Fatal(err)
		}
		if !early || told() == 0 {
			t.Fatal("not told that the journal is gone")
		}
	})
	t.Run("journal", func(t *testing.T) {
		d := newDevice(t, "A", Options{})
		told := free(t, d)
		d.journal.close()
		d.src.write("doc", "data", time.Now())
		_ = d.Changed(t.Context(), "c", "doc")
		if told() == 0 {
			t.Fatal("not told of")
		}
	})
	t.Run("taken, merged, damaged", func(t *testing.T) {
		bad := Options{Merge: func(string, []byte, []byte, []byte) ([]byte, error) { return nil, no }}
		a, b := newDevice(t, "A", bad), newDevice(t, "B", bad)
		at, bt := free(t, a), free(t, b)
		a.put("doc", "1")
		b.put("doc", "2")
		mustMeet(t, a, b)
		if at()+bt() < 2 {
			t.Fatal(at(), bt())
		}
		was := bt()
		b.src.damage("doc")
		if err := b.Mend(t.Context(), 0); err != nil || bt() != was+1 {
			t.Fatal(err, bt())
		}
		mustMeet(t, a, b)
		if bt() < was+2 {
			t.Fatal("not told that it is mended")
		}
	})
}

// A device taken out while the disk fails is out, and Remove says so only when
// it is written down.
func TestRemoveNotSaved(t *testing.T) {
	d := newDevice(t, "A", Options{})
	peer := addr(5)
	if err := d.Add(peer); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(d.cfg.Dir, "device.json.new")
	block := func(on bool) {
		t.Helper()
		var err error
		if on {
			err = os.Mkdir(tmp, 0o700)
		} else {
			err = os.Remove(tmp)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	block(true)
	for range 3 {
		if d.Remove(peer) == nil {
			t.Fatal("said to be out, and is on the disk")
		}
		if len(d.Devices()) != 0 {
			t.Fatal("it is ours still")
		}
	}
	if d.Node.Close() == nil {
		t.Fatal("Close does not tell")
	}
	block(false)
	d.open()
	if got := d.Devices(); len(got) != 1 {
		t.Fatal(got) // as Close said
	}
	block(true)
	if d.Remove(peer) == nil || d.Add(addr(6)) == nil {
		t.Fatal("saved nowhere")
	}
	if d.Add(peer) == nil {
		t.Fatal("added, and not saved")
	}
	block(false)
	if err := d.Remove(peer); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(d.cfg.Dir, "device.json"))
	if strings.Contains(string(b), peer) {
		t.Fatal("still on the disk")
	}
	block(true)
	_ = d.Add(addr(6))
	block(false)
	d.restart()
	if got := d.Devices(); len(got) != 0 {
		t.Fatal(got)
	}
}

// Close writes the list down if the disk is well by then, and so does Serve.
func TestRemoveSavedLater(t *testing.T) {
	for name, later := range map[string]func(*testing.T, *device){
		"Close": func(t *testing.T, d *device) {},
		"Serve": func(t *testing.T, d *device) {
			serve(t, d)
			eventually(t, "written", func() bool {
				d.mu.Lock()
				defer d.mu.Unlock()
				return !d.unsaved
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := newWeb().device(t, 1)
			if err := d.Add(addr(2)); err != nil {
				t.Fatal(err)
			}
			tmp := filepath.Join(d.cfg.Dir, "device.json.new")
			if err := os.Mkdir(tmp, 0o700); err != nil {
				t.Fatal(err)
			}
			if d.Remove(addr(2)) == nil {
				t.Fatal("saved")
			}
			if err := os.Remove(tmp); err != nil {
				t.Fatal(err)
			}
			later(t, d)
			if name == "Close" {
				if err := d.Node.Close(); err != nil {
					t.Fatal(err)
				}
			}
			s, err := loadSelf(d.cfg.Dir)
			if err != nil || len(s.Devices) != 0 {
				t.Fatal(s.Devices, err)
			}
		})
	}
}

func TestDirNeeded(t *testing.T) {
	t.Chdir(t.TempDir())
	if _, err := Open(Config{Address: addr(1)}); err == nil {
		t.Fatal("opened in no folder")
	}
	if es, _ := os.ReadDir("."); len(es) != 0 {
		t.Fatal("something is made: ", es)
	}
	n, err := Open(Config{Address: addr(1), Dir: "state"})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if !filepath.IsAbs(n.Dir()) {
		t.Fatal(n.Dir())
	}
}

// What a device may have us hold is counted over all its connections.
func TestBudget(t *testing.T) {
	block := make(chan struct{})
	handle := func(ctx context.Context, _ string, _ json.RawMessage) (any, error) {
		select {
		case <-block:
		case <-ctx.Done():
		}
		return true, nil
	}
	b := &budget{}
	begin := func() (net.Conn, chan error) {
		x, y := net.Pipe()
		r := newRPC(x)
		r.handle, r.budget = handle, b
		ended := make(chan error, 1)
		go func() { ended <- r.run(context.Background()) }()
		t.Cleanup(func() { y.Close() })
		return y, ended
	}
	one, oneEnded := begin()
	two, twoEnded := begin()
	ask := []byte(`{"jsonrpc":"2.0","id":7,"method":"x"}`)
	for i := range maxRequests {
		to := one
		if i%2 == 1 {
			to = two
		}
		if _, err := to.Write(frame(frameJSON, string(ask))); err != nil {
			t.Fatal(err)
		}
	}
	// One more is refused, on either; and what is not asked for an answer to
	// is dropped.
	if _, err := one.Write(frame(frameJSON, `{"jsonrpc":"2.0","method":"x"}`)); err != nil {
		t.Fatal(err)
	}
	for _, c := range []net.Conn{one, two} {
		if _, err := c.Write(frame(frameJSON, string(ask))); err != nil {
			t.Fatal(err)
		}
		if _, got := readFrame(t, c); !strings.Contains(got, `"code":4`) {
			t.Fatal(got)
		}
	}
	// One that asks on and reads nothing is cut off, not held in memory.
	_ = two.SetWriteDeadline(time.Now().Add(10 * time.Second))
	sent := 0
	for ; sent < 3*maxRequests; sent++ {
		if _, err := two.Write(frame(frameJSON, string(ask))); err != nil {
			break
		}
	}
	if sent < maxRequests || sent > maxRequests+3 {
		t.Fatal("cut off after ", sent)
	}
	two.Close()
	if err := <-twoEnded; err == nil {
		t.Fatal("no reason")
	}
	// The bytes: a frame there is no room for ends the connection.
	if !b.take(maxHeld-b.bytes-10, 0) {
		t.Fatal("no room")
	}
	if _, err := one.Write([]byte{frameJSON, 0, 0, 0, 11}); err != nil {
		t.Fatal(err)
	}
	if err := <-oneEnded; err == nil || errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	b.give(b.bytes, 0)
	if b.requests != 0 {
		t.Fatal(b.requests, " are held after the end")
	}
	// All is given back, whatever came.
	c, ended := begin()
	close(block)
	for _, f := range [][]byte{frame(9, "later"), frame(frameBytes, "12345678x"), frame(frameJSON, `{"jsonrpc":"2.0","id":9,"result":1}`), frame(frameJSON, string(ask))} {
		if _, err := c.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	readFrame(t, c)
	if _, err := c.Write([]byte{frameJSON, 0, 0, 0, 5, 1}); err != nil {
		t.Fatal(err)
	}
	c.Close()
	<-ended
	c, ended = begin()
	if _, err := c.Write(frame(frameJSON, "{")); err != nil {
		t.Fatal(err)
	}
	<-ended
	if b.bytes != 0 || b.requests != 0 {
		t.Fatal(b.bytes, b.requests)
	}
}

// Of one device's connections the oldest makes room; another device's are its
// own.
func TestSessionsBound(t *testing.T) {
	a := newDevice(t, "A", Options{})
	peer, other := addr(2), addr(3)
	for _, p := range []string{peer, other} {
		if err := a.Add(p); err != nil {
			t.Fatal(err)
		}
	}
	connect := func(p string) *Session {
		x, y := net.Pipe()
		t.Cleanup(func() { y.Close() })
		return a.Connect(t.Context(), x, p)
	}
	far := connect(other)
	var all []*Session
	for range maxSessions + 3 {
		all = append(all, connect(peer))
	}
	for _, s := range all[:3] {
		<-s.done
	}
	a.mu.Lock()
	left := a.of(peer)
	a.mu.Unlock()
	if !slices.Equal(left, all[3:]) || far.closed.Load() || far.rpc.budget == all[3].rpc.budget || all[3].rpc.budget != all[4].rpc.budget {
		t.Fatal(len(left), far.closed.Load())
	}
	// Those that end slowly count too.
	a.mu.Lock()
	for i := range maxSessions {
		a.sessions[&Session{peer: peer, nth: uint64(1000 + i)}] = true
	}
	for _, s := range a.of(peer)[maxSessions:] {
		s.closed.Store(true)
	}
	a.mu.Unlock()
	if s := connect(peer); !s.closed.Load() {
		t.Fatal("one more is let in")
	}
	a.mu.Lock()
	for s := range a.sessions {
		if s.node == nil {
			delete(a.sessions, s)
		}
	}
	a.mu.Unlock()
	for _, s := range append(all, far) {
		s.Close()
		<-s.done
	}
	eventually(t, "forgotten", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return len(a.budgets) == 0 && len(a.sessions) == 0
	})
}

// A disk with no locks is told of; an error of the disk is an error.
func TestNoLocks(t *testing.T) {
	was := lockFile
	defer func() { lockFile = was }()
	lockFile = func(path string) (io.Closer, error) {
		c, err := was(path)
		return c, errors.Join(err, disk.ErrNoLock)
	}
	var told error
	cfg := Config{Dir: t.TempDir(), Address: addr(1), OnError: func(_, _ string, err error) { told = err }}
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(told, ErrNoLock) {
		t.Fatal(told)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	lockFile = func(string) (io.Closer, error) { return nil, syscall.EIO }
	if _, err := Open(cfg); !errors.Is(err, syscall.EIO) || errors.Is(err, ErrInUse) {
		t.Fatal(err)
	}
}
