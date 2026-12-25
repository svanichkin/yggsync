// Package yggtest tries yggsync over real Yggdrasil nodes. It is a module of
// its own so that yggsync needs no other.
package yggtest

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"io"
	"io/fs"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/ygg"
	"github.com/svanichkin/yggsync"
	"github.com/yggdrasil-network/yggdrasil-go/src/address"
	ycfg "github.com/yggdrasil-network/yggdrasil-go/src/config"
	ycore "github.com/yggdrasil-network/yggdrasil-go/src/core"
)

var _ yggsync.Network = (*ygg.Node)(nil)

func TestAddressOf(t *testing.T) {
	for range 2000 {
		k, _, _ := ed25519.GenerateKey(nil)
		if n := rand.IntN(4); n > 0 { // leading ones once inverted
			clear(k[:n])
		}
		a := address.AddrForKey(k)
		want := net.IP(a[:]).String()
		if got := yggsync.AddressOf(k); got != want {
			t.Fatalf("%x: %s, not %s", k, got, want)
		}
	}
}

// memory is a Source in memory.
type memory struct {
	mu    sync.Mutex
	items map[string]yggsync.Item
	data  map[string][]byte
	n     int
}

func (m *memory) List(context.Context) ([]yggsync.Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []yggsync.Item
	for _, it := range m.items {
		out = append(out, it)
	}
	return out, nil
}

func (m *memory) Stat(key string) (yggsync.Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if it, ok := m.items[key]; ok {
		return it, nil
	}
	return yggsync.Item{}, fs.ErrNotExist
}

type content struct{ *bytes.Reader }

func (content) Close() error { return nil }

func (m *memory) Open(key string) (yggsync.Content, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.items[key]; !ok {
		return nil, fs.ErrNotExist
	}
	return content{bytes.NewReader(m.data[key])}, nil
}

func (m *memory) Put(it yggsync.Item, r io.Reader, old string) (yggsync.Item, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return it, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.items[it.Key].Stamp != old {
		return it, yggsync.ErrChanged
	}
	m.n++
	it.Stamp, it.Size = strconv.Itoa(m.n), int64(len(b))
	m.items[it.Key], m.data[it.Key] = it, b
	return it, nil
}

func (m *memory) Remove(key, old string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.items[key].Stamp != old {
		return yggsync.ErrChanged
	}
	delete(m.items, key)
	return nil
}

func (m *memory) get(key string) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.data[key]
}

func device(t *testing.T, network yggsync.Network, key ed25519.PrivateKey) (*yggsync.Node, *memory) {
	t.Helper()
	m := &memory{items: map[string]yggsync.Item{}, data: map[string][]byte{}}
	n, err := yggsync.Open(yggsync.Config{Dir: t.TempDir(), Network: network, Key: key})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if err := n.Share("c", m, yggsync.Options{}); err != nil {
		t.Fatal(err)
	}
	return n, m
}

func put(t *testing.T, n *yggsync.Node, m *memory, key string, data []byte) {
	t.Helper()
	old, _ := m.Stat(key)
	if _, err := m.Put(yggsync.Item{Key: key, Modified: time.Now().UnixMilli()}, bytes.NewReader(data), old.Stamp); err != nil {
		t.Fatal(err)
	}
	if err := n.Changed(t.Context(), "c", key); err != nil {
		t.Fatal(err)
	}
}

func serve(t *testing.T, ns ...*yggsync.Node) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, n := range ns {
		wg.Go(func() { _ = n.Serve(ctx) })
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
}

func arrives(t *testing.T, m *memory, key string, data []byte, in time.Duration) {
	t.Helper()
	start := time.Now()
	for !bytes.Equal(m.get(key), data) {
		if time.Since(start) > in {
			t.Fatalf("%s did not come in %v", key, in)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("%s, %d bytes, came in %v", key, len(data), time.Since(start).Round(time.Millisecond))
}

func noise(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.NewChaCha8([32]byte{1}).Read(b)
	return b
}

func introduce(t *testing.T, a, b *yggsync.Node) {
	t.Helper()
	if err := a.Add(b.Address()); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(a.Address()); err != nil {
		t.Fatal(err)
	}
}

// Two nodes inside apps, joined over localhost. One signs with its node's
// key, the other with one of its own.
func TestNodes(t *testing.T) {
	hub := node(t, "")
	ln, err := hub.Core.Listen(&url.URL{Scheme: "tcp", Host: "127.0.0.1:0"}, "")
	if err != nil {
		t.Fatal(err)
	}
	peer := "tcp://" + ln.Addr().String()
	ya, yb := node(t, peer), node(t, peer)
	a, ma := device(t, ya, ed25519.PrivateKey(ya.Config.PrivateKey))
	b, mb := device(t, yb, nil)
	if a.Address() != ya.Core.Address().String() {
		t.Fatal(a.Address())
	}
	introduce(t, a, b)
	put(t, a, ma, "x", []byte("1"))
	serve(t, a, b)
	arrives(t, mb, "x", []byte("1"), 20*time.Second)
	put(t, b, mb, "y", noise(5<<20))
	arrives(t, ma, "y", noise(5<<20), 20*time.Second)
	if err := a.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := a.Verify(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// The Yggdrasil installed on this computer, and a node of our own that finds
// it through the internet. YGGSYNC_SYSTEM=1 runs it.
func TestSystem(t *testing.T) {
	if os.Getenv("YGGSYNC_SYSTEM") == "" {
		t.Skip("needs Yggdrasil installed and the internet: YGGSYNC_SYSTEM=1")
	}
	y, err := ygg.New(filepath.Join(t.TempDir(), "ygg.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer y.Close()
	a, ma := device(t, nil, nil)
	b, mb := device(t, y, nil)
	introduce(t, a, b)
	put(t, a, ma, "x", []byte("1"))
	put(t, b, mb, "y", noise(1<<20))
	serve(t, a, b)
	arrives(t, mb, "x", []byte("1"), 60*time.Second)
	arrives(t, ma, "y", noise(1<<20), 60*time.Second)
}

func node(t *testing.T, peer string) *ygg.Node {
	t.Helper()
	cfg := ycfg.GenerateConfig()
	core, err := ycore.New(cfg.Certificate, quiet{})
	if err != nil {
		t.Fatal(err)
	}
	y := &ygg.Node{Core: core, Config: cfg}
	t.Cleanup(func() { _ = y.Close() })
	if peer != "" {
		u, _ := url.Parse(peer)
		if err := core.AddPeer(u, ""); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := y.StartNetstack(); err != nil {
		t.Fatal(err)
	}
	return y
}

type quiet struct{}

func (quiet) Infof(string, ...any)  {}
func (quiet) Infoln(...any)         {}
func (quiet) Warnf(string, ...any)  {}
func (quiet) Warnln(...any)         {}
func (quiet) Errorf(string, ...any) {}
func (quiet) Errorln(...any)        {}
func (quiet) Debugf(string, ...any) {}
func (quiet) Debugln(...any)        {}
func (quiet) Printf(string, ...any) {}
func (quiet) Println(...any)        {}
func (quiet) Traceln(...any)        {}
