package yggsync

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/internal/disk"
)

// memory is a Source in memory.
type memory struct {
	mu     sync.Mutex
	items  map[string]memItem
	n      int
	fail   func(key string) error // of Put
	noList error                  // of List
	rule   func(key string) error // of Stat, Put, Remove: ErrIgnored and the like
	disk   map[string]memItem     // as flushing left it
	noSync error                  // of Flush
}

// flushing is one whose changes are on the disk after a Flush alone.
type flushing struct{ *memory }

func (f flushing) Flush() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.noSync == nil {
		f.disk = maps.Clone(f.items)
	}
	return f.noSync
}

func (m *memory) ruled(key string) error {
	if m.rule == nil {
		return nil
	}
	return m.rule(key)
}

type memItem struct {
	Item
	data []byte
}

func newMemory() *memory { return &memory{items: map[string]memItem{}} }

func (m *memory) List(context.Context) ([]Item, error) {
	if m.noList != nil {
		return nil, m.noList
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Item
	for _, it := range m.items {
		if m.ruled(it.Key) == nil {
			out = append(out, it.Item)
		}
	}
	return out, nil
}

func (m *memory) Stat(key string) (Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.ruled(key); err != nil {
		return Item{}, err
	}
	it, ok := m.items[key]
	if !ok {
		return Item{}, fs.ErrNotExist
	}
	return it.Item, nil
}

func (m *memory) Open(key string) (Content, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it, ok := m.items[key]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return bytesContent{bytes.NewReader(it.data)}, nil
}

func (m *memory) Put(it Item, r io.Reader, old string) (Item, error) {
	if m.fail != nil {
		if err := m.fail(it.Key); err != nil {
			return Item{}, err
		}
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return Item{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.ruled(it.Key); err != nil {
		return Item{}, err
	}
	if m.items[it.Key].Stamp != old {
		return Item{}, ErrChanged
	}
	return m.writeLocked(it, b), nil
}

func (m *memory) writeLocked(it Item, b []byte) Item {
	m.n++
	it.Size, it.Stamp = int64(len(b)), strconv.Itoa(m.n)
	m.items[it.Key] = memItem{it, b}
	return it
}

func (m *memory) Remove(key, old string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.items[key].Stamp != old {
		return ErrChanged
	}
	delete(m.items, key)
	return nil
}

func (m *memory) write(key, data string, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writeLocked(Item{Key: key, Modified: at.UnixMilli()}, []byte(data))
}

func (m *memory) delete(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.items, key)
}

func (m *memory) all() map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]string{}
	for k, it := range m.items {
		out[k] = it.Meta + "|" + string(it.data)
	}
	return out
}

type device struct {
	*Node
	t    testing.TB
	name string
	cfg  Config
	src  *memory
	opts Options
	skew time.Duration
	tick *atomic.Int64
	as   func(*memory) Source // nil: itself
}

// crash is the power gone: what was not flushed is lost, the index has all
// that was written to it.
func (d *device) crash() {
	d.t.Helper()
	d.src.mu.Lock()
	d.src.items = maps.Clone(d.src.disk)
	if d.src.items == nil {
		d.src.items = map[string]memItem{}
	}
	d.src.mu.Unlock()
	d.lock.Close()
	d.open()
	d.scan()
}

func TestMain(m *testing.M) {
	disk.Sync = func(*os.File) error { return nil } // slow, and no power goes here
	os.Exit(m.Run())
}

func keyOf(name string) ed25519.PrivateKey {
	h := sha256.Sum256([]byte(name))
	return ed25519.NewKeyFromSeed(h[:])
}

func newTick() *atomic.Int64 { return new(atomic.Int64) }

func newDevice(t testing.TB, name string, opts Options) *device {
	d := &device{t: t, src: newMemory(), opts: opts, name: name, cfg: Config{Dir: t.TempDir(), Key: keyOf(name), Address: AddressOf(keyOf(name).Public().(ed25519.PublicKey)), Keep: time.Millisecond}, tick: new(atomic.Int64)}
	d.open()
	t.Cleanup(func() { d.Node.Close() })
	return d
}

// checkHistory is that the journal is whole, and tells of the items.
func checkHistory(t testing.TB, d *device) {
	t.Helper()
	for _, err := range d.History() {
		if err != nil {
			t.Fatalf("%s: %v", d.name, err)
		}
	}
}

// ownKey is a device whose address is not of the key it signs with.
func ownKey(t testing.TB, name string, opts Options) *device {
	d := &device{t: t, src: newMemory(), opts: opts, name: name, tick: new(atomic.Int64)}
	d.cfg = Config{Dir: t.TempDir(), Address: AddressOf(keyOf(name).Public().(ed25519.PublicKey)), Keep: time.Millisecond}
	d.open()
	t.Cleanup(func() { d.Node.Close() })
	return d
}

func (d *device) open() {
	d.t.Helper()
	n, err := Open(d.cfg)
	if err == nil {
		n.now = d.clock
		var src Source = d.src
		if d.as != nil {
			src = d.as(d.src)
		}
		err = n.Share("c", src, d.opts)
	}
	if err != nil {
		d.t.Fatal(err)
	}
	d.Node = n
}

// together makes them the devices of one person.
func together(ds ...*device) {
	var all []string
	for _, d := range ds {
		all = append(all, d.Address())
	}
	for _, d := range ds {
		for _, a := range all {
			if a != d.Address() {
				if err := d.Add(a); err != nil {
					d.t.Fatal(err)
				}
			}
		}
	}
}

func (d *device) restart() {
	d.t.Helper()
	if err := d.Node.Close(); err != nil {
		d.t.Fatal(err)
	}
	d.open()
}

func (d *device) clock() time.Time {
	return time.UnixMilli(1_800_000_000_000 + d.tick.Add(1)).Add(d.skew)
}

func (d *device) scan() {
	d.t.Helper()
	if err := d.Scan(context.Background(), "c"); err != nil {
		d.t.Fatal(err)
	}
}

func (d *device) put(key, data string) { d.src.write(key, data, d.clock()); d.scan() }
func (d *device) del(key string)       { d.src.delete(key); d.scan() }

// cut is a connection that breaks after so many bytes written.
type cut struct {
	net.Conn
	left    *atomic.Int64
	written *atomic.Int64
}

func (c cut) Write(b []byte) (int, error) {
	if c.written != nil {
		c.written.Add(int64(len(b)))
	}
	if c.left != nil && c.left.Add(-int64(len(b))) < 0 {
		c.Conn.Close()
		return 0, io.ErrClosedPipe
	}
	return c.Conn.Write(b)
}

// meet has two devices pull from each other at once, over a connection that
// breaks after left bytes (0: it does not).
func meet(a, b *device, left int64) (bytes int64, err error) {
	for _, d := range []*device{a, b} { // of one person, if only now
		_ = d.Add(a.Address())
		_ = d.Add(b.Address())
	}
	x, y := net.Pipe()
	var l *atomic.Int64
	if left > 0 {
		l = new(atomic.Int64)
		l.Store(left)
	}
	var w atomic.Int64
	sa := a.Connect(context.Background(), cut{x, l, &w}, b.Address())
	sb := b.Connect(context.Background(), cut{y, l, &w}, a.Address())
	var wg sync.WaitGroup
	var ea, eb error
	wg.Go(func() { ea = sa.Pull(context.Background()) })
	wg.Go(func() { eb = sb.Pull(context.Background()) })
	wg.Wait()
	sa.Close()
	sb.Close()
	<-sa.done
	<-sb.done
	return w.Load(), errors.Join(ea, eb)
}

// settle has all meet until nothing changes any more.
func settle(t testing.TB, ds []*device) {
	t.Helper()
	for range 20 {
		before := fmt.Sprint(state(ds))
		for i, a := range ds {
			for _, b := range ds[i+1:] {
				// As Run does: again as long as the other has news.
				for n := 1; ; n++ {
					if _, err := meet(a, b, 0); err != nil {
						t.Fatal(err)
					}
					if maps.Equal(a.versions(), b.versions()) {
						break
					}
					if n == 4 {
						t.Fatalf("%s and %s do not come to one", a.name, b.name)
					}
				}
			}
		}
		if fmt.Sprint(state(ds)) == before {
			for _, d := range ds[1:] {
				if x, y := ds[0].src.all(), d.src.all(); !maps.Equal(x, y) {
					t.Fatalf("%s and %s differ:\n%v\n%v", ds[0].name, d.name, x, y)
				}
			}
			return
		}
	}
	t.Fatal("the devices go on changing each other")
}

func (d *device) versions() map[string]string {
	out := map[string]string{}
	for k, e := range d.collection("c").idx.entries {
		if !e.Deleted { // of those deleted, one may have forgotten
			out[k] = fmt.Sprint(e.Version, e.id())
		}
	}
	return out
}

func state(ds []*device) (out []string) {
	for _, d := range ds {
		c := d.collection("c")
		for _, k := range slices.Sorted(maps.Keys(c.idx.entries)) {
			e := c.idx.entries[k]
			out = append(out, fmt.Sprint(d.name, k, e.Version, e.id()))
		}
	}
	return out
}

// mergeWords is a merge of sets of words: what either side added or took out.
func mergeWords(_ string, base, a, b []byte) ([]byte, error) {
	in := func(s []byte) map[string]bool {
		m := map[string]bool{}
		for _, w := range strings.Fields(string(s)) {
			m[w] = true
		}
		return m
	}
	o, x, y := in(base), in(a), in(b)
	out := map[string]bool{}
	for w := range x {
		out[w] = y[w] || !o[w]
	}
	for w := range y {
		out[w] = x[w] || !o[w]
	}
	maps.DeleteFunc(out, func(_ string, keep bool) bool { return !keep })
	return []byte(strings.Join(slices.Sorted(maps.Keys(out)), " ")), nil
}

// TestAnyOrder: whatever the devices do and in whatever order they meet,
// with connections cut, programs begun anew and an index lost, they come to
// be the same.
func TestAnyOrder(t *testing.T) {
	seeds := 150
	if testing.Short() {
		seeds = 20
	}
	for name, opts := range map[string]Options{
		"both": {}, "newest": {Conflict: Newest}, "merge": {Merge: mergeWords}, "flushing": {},
	} {
		t.Run(name, func(t *testing.T) {
			for seed := range seeds {
				t.Run(strconv.Itoa(seed), func(t *testing.T) {
					t.Parallel()
					r := rand.New(rand.NewPCG(uint64(seed), 7))
					var ds []*device
					for i := range 3 + r.IntN(2) {
						who := string(rune('A' + i))
						d := newDevice(t, who, opts)
						if i%2 == 1 {
							d = ownKey(t, who, opts)
						}
						if name == "flushing" {
							d.as = func(m *memory) Source { return flushing{m} }
							if err := d.Node.Close(); err != nil {
								t.Fatal(err)
							}
							d.open()
						}
						d.skew = time.Duration(r.IntN(5)-2) * time.Hour
						ds = append(ds, d)
					}
					together(ds...)
					for step := range 60 {
						d := ds[r.IntN(len(ds))]
						key := "k" + strconv.Itoa(r.IntN(4)) + ".txt"
						switch n := r.IntN(100); {
						case n < 40:
							words := []string{d.name + strconv.Itoa(step)}
							for w := range 3 {
								if r.IntN(2) == 0 {
									words = append(words, "w"+strconv.Itoa(w))
								}
							}
							d.put(key, strings.Join(words, " "))
						case n < 50:
							d.del(key)
						case n < 53:
							if d.as != nil && r.IntN(2) == 0 {
								d.crash()
							} else {
								d.restart()
							}
						case n < 55:
							if err := d.Trim(); err != nil {
								t.Fatal(err)
							}
						case n < 57:
							if err := d.Node.Close(); err != nil {
								t.Fatal(err)
							}
							if err := os.RemoveAll(filepath.Join(d.cfg.Dir, "index")); err != nil {
								t.Fatal(err)
							}
							d.open()
							d.scan()
						default:
							o := ds[r.IntN(len(ds))]
							if o == d {
								continue
							}
							left := int64(0)
							if r.IntN(3) == 0 {
								left = 1 + r.Int64N(6000)
							}
							if _, err := meet(d, o, left); err != nil && left == 0 {
								t.Fatal(err)
							}
						}
					}
					settle(t, ds)
					for _, d := range ds {
						checkHistory(t, d)
					}
				})
			}
		})
	}
}

// TestNothingLost: with KeepBoth, everything written apart is somewhere.
func TestNothingLost(t *testing.T) {
	for seed := range 50 {
		r := rand.New(rand.NewPCG(uint64(seed), 9))
		var ds []*device
		for i := range 4 {
			d := newDevice(t, string(rune('A'+i)), Options{})
			d.skew = time.Duration(r.IntN(5)-2) * time.Hour
			d.put("one.txt", "by "+d.name)
			ds = append(ds, d)
		}
		for range 6 {
			i, j := r.IntN(4), r.IntN(4)
			if i != j {
				_, _ = meet(ds[i], ds[j], r.Int64N(4000))
			}
		}
		settle(t, ds)
		all := slices.Collect(maps.Values(ds[0].src.all()))
		for _, d := range ds {
			if !slices.Contains(all, "|by "+d.name) {
				t.Fatalf("seed %d: what %s wrote is lost: %v", seed, d.name, ds[0].src.all())
			}
		}
	}
}
