package yggsync

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// web is a network in memory, of nodes by their addresses.
type web struct {
	mu        sync.Mutex
	listeners map[string]*webListener
}

type webNode struct {
	*web
	address string
}

type webAddr string

func (webAddr) Network() string  { return "tcp" }
func (a webAddr) String() string { return net.JoinHostPort(string(a), "7778") }

type webConn struct {
	net.Conn
	remote webAddr
}

func (c webConn) RemoteAddr() net.Addr { return c.remote }

type webListener struct {
	node  webNode
	conns chan net.Conn
	gone  chan struct{}
	once  sync.Once
}

func (l *webListener) Addr() net.Addr { return webAddr(l.node.address) }
func (l *webListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.gone:
		return nil, net.ErrClosed
	}
}

func (l *webListener) Close() error {
	l.once.Do(func() {
		l.node.mu.Lock()
		delete(l.node.listeners, l.node.address)
		l.node.mu.Unlock()
		close(l.gone)
	})
	return nil
}

func (w webNode) ListenTCP(int) (net.Listener, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.listeners[w.address] != nil {
		return nil, errors.New("address in use")
	}
	l := &webListener{node: w, conns: make(chan net.Conn), gone: make(chan struct{})}
	w.listeners[w.address] = l
	return l, nil
}

func (w webNode) DialTCP(address string, _ int) (net.Conn, error) {
	w.mu.Lock()
	l := w.listeners[address]
	w.mu.Unlock()
	if l == nil {
		return nil, errors.New("refused")
	}
	x, y := net.Pipe()
	select {
	case l.conns <- webConn{y, webAddr(w.address)}:
		return webConn{x, webAddr(address)}, nil
	case <-l.gone:
		return nil, errors.New("refused")
	}
}

func addr(i int) string { return fmt.Sprintf("201::%d", i) }

func (w *web) device(t *testing.T, i int) *device {
	d := &device{t: t, name: addr(i), src: newMemory(), tick: newTick(), cfg: Config{Dir: t.TempDir(), Network: webNode{w, addr(i)}}}
	d.open()
	t.Cleanup(func() { d.Node.Close() })
	return d
}

func newWeb() *web { return &web{listeners: map[string]*webListener{}} }

func serve(t *testing.T, ds ...*device) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, d := range ds {
		wg.Go(func() {
			if err := d.Serve(ctx); !errors.Is(err, context.Canceled) {
				t.Errorf("%s: %v", d.name, err)
			}
		})
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
}

func eventually(t *testing.T, what string, is func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !is(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("not in 10 s: " + what)
		}
	}
}

// The devices find each other, are told of changes, and a stranger gets
// nothing; what is taken out gets nothing more.
func TestServe(t *testing.T) {
	w := newWeb()
	a, b, stranger := w.device(t, 1), w.device(t, 2), w.device(t, 3)
	together(a, b)
	if err := stranger.Add(a.Address()); err != nil {
		t.Fatal(err)
	}
	a.put("x", "1")
	serve(t, a, b, stranger)
	has := func(d *device, key, val string) func() bool {
		return func() bool { return d.src.all()[key] == "|"+val }
	}
	eventually(t, "x on b", has(b, "x", "1"))
	b.put("y", "2")
	eventually(t, "y on a", has(a, "y", "2"))
	if err := stranger.Sync(t.Context()); err == nil || len(stranger.src.all()) != 0 {
		t.Fatal("a stranger was answered", err)
	}
	if err := a.Remove(b.Address()); err != nil {
		t.Fatal(err)
	}
	b.put("z", "3")
	if err := b.Sync(t.Context()); err == nil || a.src.all()["z"] != "" {
		t.Fatal("one taken out was answered", err)
	}
	if err := a.Add(b.Address()); err != nil { // and back
		t.Fatal(err)
	}
	eventually(t, "z on a", has(a, "z", "3"))
}

func TestSync(t *testing.T) {
	w := newWeb()
	a, b, away := w.device(t, 1), w.device(t, 2), w.device(t, 3)
	together(a, b, away)
	serve(t, b)
	eventually(t, "b listens", func() bool {
		c, err := webNode{w, a.Address()}.DialTCP(b.Address(), Port)
		if err == nil {
			c.Close()
		}
		return err == nil
	})
	a.put("x", "1")
	b.put("y", "2")
	err := a.Sync(t.Context())
	if err == nil || !strings.Contains(err.Error(), away.Address()) || strings.Contains(err.Error(), b.Address()) {
		t.Fatal(err)
	}
	both := map[string]string{"x": "1", "y": "2"}
	want(t, a, both) // when Sync ends, on both sides
	want(t, b, both)
	b.src.fail = func(string) error { return errors.New("no space") }
	a.put("z", "3")
	if err := a.Sync(t.Context()); err == nil || !strings.Contains(err.Error(), b.Address()) {
		t.Fatal("b could not take it, and that is not told:", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := a.Sync(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestDevices(t *testing.T) {
	a := newWeb().device(t, 1)
	for _, bad := range []string{"", "x", "::1", "192.168.1.1", "fe80::1", "301::1", a.Address()} {
		if a.Add(bad) == nil {
			t.Errorf("%q was added", bad)
		}
	}
	if err := errors.Join(a.Add("0201:0::0002"), a.Add("201::2"), a.Add("201::3"), a.Remove("201::3"), a.Remove("201::4")); err != nil {
		t.Fatal(err)
	}
	if a.Remove("x") == nil {
		t.Error(`"x" was removed`)
	}
	a.restart()
	if d := a.Devices(); len(d) != 1 || d[0] != "201::2" {
		t.Fatal(d)
	}
}

// A device signs with a key made here; one that never met it learns the key
// from the one between them, and its journal says so.
func TestKeysLearned(t *testing.T) {
	w := newWeb()
	a, b, c := w.device(t, 1), w.device(t, 2), w.device(t, 3)
	together(a, b, c)
	a.put("x", "1")
	mustMeet(t, a, b)
	mustMeet(t, b, c)
	want(t, c, map[string]string{"x": "1"})
	if es := events(t, c); es[0].Change.By != a.Address() || es[0].Peer != b.Address() {
		t.Fatalf("%+v", es)
	}
	if es := events(t, c); !es[0].Told {
		t.Fatal("c never met a, and does not say so")
	}
	if es := events(t, b); es[0].Told {
		t.Fatal("b met a")
	}
	// A device made anew, with another key, goes on.
	_ = a.Node.Close()
	if err := os.RemoveAll(a.cfg.Dir); err != nil {
		t.Fatal(err)
	}
	a.open()
	together(a, b, c)
	a.put("x", "2")
	settle(t, []*device{a, b, c})
	if c.src.all()["x"] != "|2" {
		t.Fatal(c.src.all())
	}
	if err := c.Verify(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// A device that signs with its node's key: no other passes for it.
func TestNodesKey(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	a.put("x", "1")
	mustMeet(t, a, b)
	other := keyOf("another").Public().(ed25519.PublicKey)
	k := keyOf("another")
	r := Record{Key: "x", Version: Version{"A": 1}, By: a.Address(), Signer: other}
	r.Sig = ed25519.Sign(k, r.change("c").message())
	if err := b.learnAll(addr(9), keys{a.Address(): {other}}, "c", []Record{r}, nil); err != nil {
		t.Fatal(err)
	}
	if b.signs(a.Address(), other) {
		t.Fatal("another key was taken for it")
	}
	if events(t, b)[0].Told {
		t.Fatal("its address is proof")
	}
}

type deaf struct{ Network }

func (deaf) ListenTCP(int) (net.Listener, error) { return nil, errors.New("down") }

func TestAddress(t *testing.T) {
	dir := t.TempDir()
	open := func(c Config) (string, error) {
		c.Dir = dir
		n, err := Open(c)
		if err != nil {
			return "", err
		}
		return n.Address(), n.Close()
	}
	if a, err := open(Config{Network: deaf{}}); err == nil {
		t.Fatal("an address from nowhere:", a)
	}
	for _, c := range []struct {
		Config
		want string
	}{
		{Config{Network: webNode{newWeb(), addr(1)}}, addr(1)},
		{Config{Network: deaf{}}, addr(1)}, // as it was the last time
		{Config{Address: "0201::0005"}, addr(5)},
	} {
		if a, err := open(c.Config); a != c.want || err != nil {
			t.Errorf("%q, %v, not %s", a, err, c.want)
		}
	}
	for _, c := range []Config{{Address: "::1"}, {Address: addr(1), Key: ed25519.PrivateKey("short")}} {
		if _, err := open(c); err == nil {
			t.Errorf("%+v was opened", c)
		}
	}
	if _, err := addressOn(webNode{newWeb(), "::1"}, Port); err == nil {
		t.Error("::1 passed for a Yggdrasil address")
	}
	if err := os.WriteFile(filepath.Join(dir, "device.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := open(Config{Address: addr(1)}); err == nil {
		t.Error("a damaged device.json was opened, and its devices lost")
	}
}

func TestSystem(t *testing.T) {
	ip := func(s string) net.Addr {
		i, n, err := net.ParseCIDR(s)
		if err != nil {
			t.Fatal(err)
		}
		n.IP = i
		return n
	}
	s := system{func() ([]net.Addr, error) {
		return []net.Addr{ip("192.168.1.2/24"), ip("fe80::1/64"), ip("2001:db8::1/64"), ip("300:1::1/64"), ip("201:62db::1/7")}, nil
	}}
	if a, err := s.address(); a != "201:62db::1" || err != nil {
		t.Fatal(a, err)
	}
	none := system{func() ([]net.Addr, error) { return []net.Addr{ip("127.0.0.1/8")}, nil }}
	if _, err := none.address(); !errors.Is(err, ErrNoYggdrasil) {
		t.Fatal(err)
	}
	if _, err := none.ListenTCP(Port); !errors.Is(err, ErrNoYggdrasil) {
		t.Fatal(err)
	}
	if _, err := none.DialTCP(addr(1), Port); !errors.Is(err, ErrNoYggdrasil) {
		t.Fatal("dialled with no Yggdrasil:", err)
	}
	// An address that is no longer on this computer: nothing goes out from
	// another.
	stale := system{func() ([]net.Addr, error) { return []net.Addr{ip("201:dead::1/7")}, nil }}
	if c, err := stale.DialTCP(addr(1), Port); err == nil {
		c.Close()
		t.Fatal("dialled from another address")
	}
}

func TestVerify(t *testing.T) {
	a := newDevice(t, "A", Options{})
	for _, k := range []string{"good", "bad", "changed", "gone"} {
		a.put(k, k)
	}
	a.del("gone")
	if err := a.Verify(t.Context()); err != nil {
		t.Fatal(err)
	}
	a.src.mu.Lock()
	bad := a.src.items["bad"]
	bad.data = []byte("bxd") // the stamp the same
	a.src.items["bad"] = bad
	a.src.mu.Unlock()
	a.src.write("changed", "not scanned", a.clock())
	err := a.Verify(t.Context())
	if !errors.Is(err, ErrDamaged) || !strings.Contains(err.Error(), "bad") || strings.Contains(err.Error(), "changed:") {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := a.Verify(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// Strangers in their thousands get nothing and cost nothing lasting, and the
// devices are served meanwhile.
func TestFlood(t *testing.T) {
	w := newWeb()
	a, b := w.device(t, 1), w.device(t, 2)
	together(a, b)
	serve(t, a)
	eventually(t, "a listens", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.listeners[a.Address()] != nil
	})
	before := runtime.NumGoroutine()
	var strangers sync.WaitGroup
	for i := range 20 {
		strangers.Go(func() {
			for range 500 {
				c, err := webNode{w, addr(100 + i)}.DialTCP(a.Address(), Port)
				if err != nil {
					t.Error(err)
					return
				}
				if n, err := c.Read(make([]byte, 1)); n != 0 || err == nil {
					t.Error("a stranger was answered")
				}
			}
		})
	}
	b.put("x", "1")
	if err := b.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	want(t, a, map[string]string{"x": "1"})
	strangers.Wait()
	eventually(t, "nothing left of them", func() bool { return runtime.NumGoroutine() <= before+5 })
	// b's own may be ending still: nobody else's is there.
	eventually(t, "b is gone", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		for s := range a.sessions {
			if s.peer != b.Address() {
				t.Fatal("a session with ", s.peer)
			}
		}
		return len(a.sessions) == 0
	})
}

type tired struct {
	webNode
	fails *atomic.Int32
}

type tiredListener struct {
	net.Listener
	fails *atomic.Int32
}

func (n tired) ListenTCP(port int) (net.Listener, error) {
	ln, err := n.webNode.ListenTCP(port)
	return tiredListener{ln, n.fails}, err
}

func (l tiredListener) Accept() (net.Conn, error) {
	if l.fails.Add(-1) >= 0 {
		return nil, errors.New("too many open files")
	}
	return l.Listener.Accept()
}

func TestAcceptFails(t *testing.T) {
	w := newWeb()
	a, b := w.device(t, 1), w.device(t, 2)
	together(a, b)
	fails := new(atomic.Int32)
	fails.Store(3)
	a.network = tired{webNode{w, a.Address()}, fails}
	b.put("x", "1")
	serve(t, a, b)
	eventually(t, "x on a", func() bool { return a.src.all()["x"] == "|1" })
}

// What a stranger costs over real TCP, its own side too.
func BenchmarkStranger(b *testing.B) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	n := &Node{devices: map[string]bool{}}
	b.Run("connection", func(b *testing.B) {
		for b.Loop() {
			c, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			s, err := ln.Accept()
			if err != nil {
				b.Fatal(err)
			}
			drop(s)
			drop(c)
		}
	})
	b.Run("check", func(b *testing.B) {
		from := &net.TCPAddr{IP: net.ParseIP("201:62db:c41e::1"), Port: 5}
		for b.Loop() {
			if d, ok := parse(hostOf(from)); !ok || n.ours(d) {
				b.Fatal()
			}
		}
	})
}
