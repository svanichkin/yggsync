package cases

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/folder"
	"github.com/svanichkin/yggsync/kv"
	"github.com/svanichkin/yggsync/text"
)

// air is a network the devices are found in by their addresses.
type air struct {
	gate  sync.RWMutex // held: nothing goes over
	mu    sync.Mutex
	there map[string]*station
}

// station is a device's place in it.
type station struct {
	air     *air
	address string
	in      chan net.Conn
	mu      sync.Mutex
	off     bool
	conns   []net.Conn
}

type airAddr string

func (airAddr) Network() string  { return "tcp" }
func (a airAddr) String() string { return net.JoinHostPort(string(a), "7778") }

type airConn struct {
	net.Conn
	air      *air
	from, to string
}

func (c airConn) Write(b []byte) (int, error) {
	c.air.gate.RLock()
	defer c.air.gate.RUnlock()
	return c.Conn.Write(b)
}

func (c airConn) LocalAddr() net.Addr  { return airAddr(c.from) }
func (c airConn) RemoteAddr() net.Addr { return airAddr(c.to) }

func (s *station) DialTCP(address string, _ int) (net.Conn, error) {
	s.air.mu.Lock()
	o := s.air.there[address]
	s.air.mu.Unlock()
	if o == nil {
		return nil, errors.New("nobody there")
	}
	x, y := net.Pipe()
	for _, e := range []struct {
		*station
		c net.Conn
	}{{s, x}, {o, y}} {
		e.mu.Lock()
		off := e.off
		e.conns = append(e.conns, e.c)
		e.mu.Unlock()
		if off {
			x.Close()
			return nil, errors.New("no network")
		}
	}
	select {
	case o.in <- airConn{y, s.air, address, s.address}:
		return airConn{x, s.air, s.address, address}, nil
	case <-time.After(time.Second):
		return nil, errors.New("no answer")
	}
}

// out takes the device off the network, or puts it back.
func (s *station) out(off bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.off = off
	for _, c := range s.conns {
		c.Close()
	}
	s.conns = nil
}

type listening struct {
	*station
	end  chan struct{}
	once sync.Once
}

func (s *station) ListenTCP(int) (net.Listener, error) {
	return &listening{station: s, end: make(chan struct{})}, nil
}

func (l *listening) Accept() (net.Conn, error) {
	select {
	case c := <-l.in:
		return c, nil
	case <-l.end:
		return nil, net.ErrClosed
	}
}

func (l *listening) Addr() net.Addr { return airAddr(l.address) }
func (l *listening) Close() error   { l.once.Do(func() { close(l.end) }); return nil }

// client is a program that runs: a folder, a store and a text, in touch with the
// others all the time.
type client struct {
	*device
	net *station
	x   *text.Text
	doc *text.Doc
}

// clients are so many, all in touch with all.
func clients(t *testing.T, conflict folder.Conflict, names ...string) []*client {
	t.Helper()
	a := &air{there: map[string]*station{}}
	c, stop := context.WithCancel(ctx)
	var running sync.WaitGroup
	var all []*client
	for _, name := range names {
		seed := sha256.Sum256([]byte(name))
		key := ed25519.NewKeyFromSeed(seed[:])
		s := &station{air: a, address: yggsync.AddressOf(key.Public().(ed25519.PublicKey)), in: make(chan net.Conn)}
		a.there[s.address] = s
		d := &device{t: t, kind: files, name: name, dir: t.TempDir(), db: newTable(), errs: &problems{}}
		d.n = get(yggsync.Open(yggsync.Config{Dir: t.TempDir(), Key: key, Network: s, OnError: d.errs.add}))
		d.f = get(folder.Share(d.n, "docs", d.dir, folder.Options{Conflict: conflict, Every: 20 * time.Millisecond}))
		d.s = get(kv.Share(d.n, "settings", timed{d.db}, kv.Options{Conflict: kv.Conflict(conflict)}))
		x := get(text.Share(d.n, "texts", newTable(), text.Options{}))
		all = append(all, &client{d, s, x, get(x.Open("d"))})
	}
	for _, x := range all {
		for _, y := range all {
			if x != y {
				must(t, x.n.Add(y.n.Address()))
			}
		}
	}
	for _, x := range all {
		running.Go(func() { _ = x.n.Serve(c) })
		running.Go(func() { _ = x.f.Watch(c) })
	}
	t.Cleanup(func() {
		stop()
		running.Wait()
		for _, x := range all {
			must(t, x.x.Close(), x.f.Close(), x.s.Close(), x.n.Close())
		}
	})
	return all
}

// apart has all do it in one moment, none seeing what another did; then it all goes
// over at once.
func apart(all []*client, f func(i int, c *client)) {
	gate := &all[0].net.air.gate
	gate.Lock()
	defer gate.Unlock()
	at(all, func(i int, c *client) { f(i, c); must(c.t, c.f.Scan(ctx)) })
}

// at has all do it in one moment.
func at(all []*client, f func(i int, c *client)) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, c := range all {
		wg.Go(func() { <-start; f(i, c) })
	}
	close(start)
	wg.Wait()
}

// writeAt has the file be there whole at once, changed at that time.
func (c *client) writeAt(p, data string, at time.Time) {
	c.t.Helper()
	tmp := filepath.Join(c.t.TempDir(), "new")
	must(c.t, os.WriteFile(tmp, []byte(data), 0o666), os.Chtimes(tmp, at, at), os.Rename(tmp, c.path(p)))
}

func (c *client) rows() map[string]string {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	return maps.Clone(c.db.rows)
}

// rest waits until all have the same and nothing goes on any more.
func rest(t *testing.T, all []*client) {
	t.Helper()
	state := func() (string, int) {
		n := 0
		var one string
		for i, c := range all {
			c.doc.Take()
			s := fmt.Sprint(c.files(), c.rows(), c.doc.String())
			if i > 0 && s != one {
				return "", 0
			}
			one = s
			for _, err := range c.n.History() {
				must(t, err)
				n++
			}
		}
		return one, n
	}
	for end := time.Now().Add(60 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		s, n := state()
		if s != "" {
			time.Sleep(400 * time.Millisecond)
			if s2, n2 := state(); s2 == s && n2 == n {
				return
			}
		}
		if time.Now().After(end) {
			for _, c := range all {
				t.Logf("%s: %v %v %q", c.name, c.files(), c.rows(), c.doc.String())
			}
			t.Fatal("no rest")
		}
	}
}

// Three clients in touch at once, that change one and the same in one moment.
func TestThreeAtOnce(t *testing.T) {
	t.Parallel()
	for name, conflict := range map[string]folder.Conflict{"newest": folder.Newest, "ask": folder.Ask, "both": folder.KeepBoth} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			all := clients(t, conflict, "a", "b", "c")
			a, b, c := all[0], all[1], all[2]
			lines := "one\ntwo\nthree\nfour\nfive\n"
			a.write("list.txt", lines)
			a.write("pic.png", "0")
			a.write("d/moved.png", "m")
			a.write("d/gone.png", "g")
			must(t, a.db.Set("theme", []byte("0")))
			a.s.Changed("theme")
			soon(t, "the first come", func() bool {
				return len(b.files()) == 5 && len(c.files()) == 5 && len(c.rows()) == 1 && len(b.rows()) == 1
			})
			rest(t, all)

			// A binary file, a value: one of three. A text: all three.
			now, step := time.Now(), 0
			if conflict == folder.Ask { // two of one millisecond are answers of Resolvers to it
				step = 10
			}
			apart(all, func(i int, x *client) {
				x.writeAt("pic.png", "by "+x.name, now.Add(time.Duration(i*step)*time.Millisecond))
				x.write("list.txt", strings.Replace(lines, []string{"one", "three", "five"}[i], "by "+x.name, 1))
				must(t, x.db.Set("theme", []byte("by "+x.name)), x.doc.Edit(0, 0, "by "+x.name+"\n"))
				x.s.Changed("theme")
			})
			rest(t, all)
			f := a.files()
			if f["list.txt"] != "by a\ntwo\nby b\nfour\nby c\n" {
				t.Errorf("%q", f["list.txt"])
			}
			got := map[string]bool{}
			for k, v := range f {
				if strings.HasPrefix(k, "pic") {
					got[v] = true
				}
			}
			if conflict == folder.Ask {
				for _, w := range get(b.f.Conflicts()) {
					got[string(get(os.ReadFile(w.Earlier)))] = true
				}
			}
			if want := map[folder.Conflict]int{folder.Newest: 1, folder.Ask: 3, folder.KeepBoth: 3}[conflict]; len(got) != want || !strings.HasPrefix(f["pic.png"], "by ") {
				t.Errorf("of the three versions there are %v: %v", got, f)
			}
			if d := a.doc.String(); !strings.Contains(d, "by a\n") || !strings.Contains(d, "by b\n") || !strings.Contains(d, "by c\n") || len(d) != 15 {
				t.Errorf("%q", d)
			}

			// One renames it, one deletes, one changes.
			apart(all, func(i int, x *client) {
				switch i {
				case 0:
					must(t, os.Rename(x.path("d/moved.png"), x.path("e.png")))
				case 1:
					must(t, os.Remove(x.path("d/moved.png")))
				case 2:
					x.write("d/moved.png", "changed")
				}
			})
			apart(all, func(_ int, x *client) { _ = os.Remove(x.path("d/gone.png")) })
			rest(t, all)
			if f = b.files(); f["d/moved.png"] != "changed" || f["e.png"] != "m" || f["d/gone.png"] != "" {
				t.Error(f)
			}

			// One is away while the two others go on; it goes on too.
			c.net.out(true)
			for i := range 5 {
				at(all, func(_ int, x *client) {
					x.write(fmt.Sprint("of ", x.name, "/", i), x.name)
					must(t, x.db.Set(fmt.Sprint(x.name, i), []byte(x.name)), x.doc.Edit(0, 0, strings.ToUpper(x.name)))
					x.s.Changed(fmt.Sprint(x.name, i))
				})
			}
			soon(t, "the two in touch have it", func() bool { return b.files()["of a/4"] == "a" && a.files()["of b/4"] == "b" })
			if a.files()["of c/0"] != "" {
				t.Error("c is not away")
			}
			c.net.out(false)
			for _, x := range all { // not to wait a minute for the next dialing
				soon(t, "in touch", func() bool { return x.n.Sync(ctx) == nil })
			}
			rest(t, all)
			f, r := c.files(), c.rows()
			for i := range 5 {
				for _, x := range all {
					if f[fmt.Sprint("of ", x.name, "/", i)] != x.name || r[fmt.Sprint(x.name, i)] != x.name {
						t.Fatal(f, r)
					}
				}
			}
			for _, x := range all {
				if n := strings.Count(c.doc.String(), strings.ToUpper(x.name)); n != 5 {
					t.Errorf("of the text of %s there are %d of 5: %q", x.name, n, c.doc.String())
				}
			}
			var wrong []error
			for _, x := range all {
				must(t, x.n.Verify(ctx))
				wrong = append(wrong, x.errs.all...)
			}
			if slices.ContainsFunc(wrong, func(err error) bool { return errors.Is(err, yggsync.ErrLoop) }) {
				t.Error(wrong)
			}
		})
	}
}
