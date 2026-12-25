// Package sourcetest checks that a yggsync.Source keeps to its contract:
//
//	func TestSource(t *testing.T) {
//		sourcetest.Run(t, func(t *testing.T) yggsync.Source { return newContacts(t) })
//	}
//
// It cannot check: that List gives an error, not less, when the items cannot
// be read (their disk is gone); that a change made by the app has another
// Stamp; and that what Put or Flush wrote is there after the power is gone.
package sourcetest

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
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
)

// Run checks the sources open gives: each time a new one, with no items, that
// takes keys of latin letters and digits, any bytes up to 3 MiB (Limit) and no
// Meta.
func Run(t *testing.T, open func(t *testing.T) yggsync.Source) { Limit(t, 3<<20, open) }

// Limit is Run for a source whose items are of max bytes at the most.
func Limit(t *testing.T, max int, open func(t *testing.T) yggsync.Source) {
	run := func(name string, f func(*check)) {
		t.Run(name, func(t *testing.T) {
			f(&check{T: t, src: open(t), max: max})
		})
	}
	run("none", none)
	run("put", put)
	run("changed", changed)
	run("broken", broken)
	run("read while replaced", replaced)
	run("at once", atOnce)
	run("staged", staged)
	run("synced", func(c *check) { synced(c, open(c.T)) })
}

type check struct {
	*testing.T
	src yggsync.Source
	max int
}

const at int64 = 1_800_000_000_000 // a time of change, whole seconds

func (c *check) put(key, data, old string) yggsync.Item {
	c.Helper()
	it, err := c.src.Put(yggsync.Item{Key: key, Size: int64(len(data)), Modified: at}, bytes.NewReader([]byte(data)), old)
	if err != nil {
		c.Fatalf("Put %s over %q: %v", key, old, err)
	}
	c.has(it, data)
	return it
}

// has is that the item is there as Put gave it.
func (c *check) has(it yggsync.Item, data string) {
	c.Helper()
	if it.Stamp == "" {
		c.Fatal("an empty Stamp")
	}
	if it.Size != int64(len(data)) {
		c.Fatalf("Size %d of %d bytes", it.Size, len(data))
	}
	if it.Modified != at && it.Modified != 0 { // 0: it does not keep it
		c.Fatalf("Modified is %d, was put with %d", it.Modified, at)
	}
	if got, err := c.src.Stat(it.Key); err != nil || !same(got, it) {
		c.Fatalf("Stat gives %+v (%v), Put gave %+v", got, err, it)
	}
	all, err := c.src.List(context.Background())
	if err != nil || !slices.ContainsFunc(all, func(o yggsync.Item) bool { return same(o, it) }) {
		c.Fatalf("List has no %+v: %v (%v)", it, all, err)
	}
	if got := c.read(it.Key); got != data {
		c.Fatalf("%s: %d bytes that are not those put (%d)", it.Key, len(got), len(data))
	}
}

// same allows for a source that cannot tell Meta.
func same(got, put yggsync.Item) bool {
	if strings.HasPrefix(got.Meta, yggsync.SameMeta) {
		got.Meta = put.Meta
	}
	return got == put
}

func (c *check) read(key string) string {
	c.Helper()
	f, err := c.src.Open(key)
	if err != nil {
		c.Fatal(err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.NewSectionReader(f, 0, int64(c.max)+1))
	if err != nil {
		c.Fatal(err)
	}
	return string(b)
}

func none(c *check) {
	if all, err := c.src.List(context.Background()); err != nil || len(all) != 0 {
		c.Fatalf("a new source has %v (%v)", all, err)
	}
	if _, err := c.src.Stat("none"); !errors.Is(err, fs.ErrNotExist) {
		c.Fatalf("Stat of what is not there: %v, not fs.ErrNotExist", err)
	}
	if _, err := c.src.Open("none"); !errors.Is(err, fs.ErrNotExist) {
		c.Fatalf("Open of what is not there: %v, not fs.ErrNotExist", err)
	}
}

func put(c *check) {
	c.put("empty", "", "")
	one := c.put("a", "one", "")
	two := c.put("a", "two", one.Stamp)
	if two.Stamp == one.Stamp {
		c.Fatal("another content of the same size and time has the same Stamp")
	}
	c.put("b", noise(c.max), "")
	if err := c.src.Remove("a", two.Stamp); err != nil {
		c.Fatal(err)
	}
	if _, err := c.src.Stat("a"); !errors.Is(err, fs.ErrNotExist) {
		c.Fatalf("removed, and Stat gives %v", err)
	}
	all, err := c.src.List(context.Background())
	if err != nil || len(all) != 2 {
		c.Fatalf("two are there, List gives %v (%v)", all, err)
	}
	c.put("a", "one", "")
	if f, ok := c.src.(yggsync.Flusher); ok {
		if err := f.Flush(); err != nil {
			c.Fatal(err)
		}
	}
}

func changed(c *check) {
	one := c.put("a", "one", "")
	two := c.put("a", "two", one.Stamp)
	for _, old := range []string{"", one.Stamp} {
		_, err := c.src.Put(yggsync.Item{Key: "a", Size: 5, Modified: at}, bytes.NewReader([]byte("three")), old)
		if !errors.Is(err, yggsync.ErrChanged) {
			c.Fatalf("Put over the Stamp %q, that is not there: %v, not ErrChanged", old, err)
		}
	}
	if err := c.src.Remove("a", one.Stamp); !errors.Is(err, yggsync.ErrChanged) {
		c.Fatalf("Remove with a Stamp that is not there: %v, not ErrChanged", err)
	}
	c.has(two, "two")
	if _, err := c.src.Put(yggsync.Item{Key: "none", Size: 1, Modified: at}, bytes.NewReader([]byte("x")), one.Stamp); !errors.Is(err, yggsync.ErrChanged) {
		c.Fatalf("Put over an item that is not there: %v, not ErrChanged", err)
	}
}

type breaks struct{ left int }

func (b *breaks) Read(p []byte) (int, error) {
	if b.left == 0 {
		return 0, errors.New("broken off")
	}
	n := min(len(p), b.left)
	b.left -= n
	return n, nil
}

func broken(c *check) {
	one := c.put("a", "one", "")
	if _, err := c.src.Put(yggsync.Item{Key: "a", Size: 100, Modified: at}, &breaks{50}, one.Stamp); err == nil {
		c.Fatal("half of the bytes came, and Put tells of no error")
	}
	c.has(one, "one")
	if _, err := c.src.Put(yggsync.Item{Key: "b", Size: 100, Modified: at}, &breaks{50}, ""); err == nil {
		c.Fatal("half of the bytes came, and Put tells of no error")
	}
	if _, err := c.src.Stat("b"); !errors.Is(err, fs.ErrNotExist) {
		c.Fatalf("half of an item is left: %v", err)
	}
}

func replaced(c *check) {
	size := min(c.max, 1<<20)
	old, now := bytes.Repeat([]byte("o"), size), bytes.Repeat([]byte("n"), size)
	it := c.put("a", string(old), "")
	f, err := c.src.Open("a")
	if err != nil {
		c.Fatal(err)
	}
	b := make([]byte, size)
	_, err = f.ReadAt(b[:size/2], 0)
	if err != nil {
		c.Fatal(err)
	}
	_, err = c.src.Put(yggsync.Item{Key: "a", Size: int64(size), Modified: at}, bytes.NewReader(now), it.Stamp)
	if err != nil {
		f.Close() // a system that replaces no open file: it is tried again
		return
	}
	_, err = f.ReadAt(b[size/2:], int64(size/2))
	f.Close()
	if err == nil && !bytes.Equal(b, old) {
		c.Fatal("open, it gave half of the old bytes and half of the new")
	}
}

func atOnce(c *check) {
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			key, stamp := "k"+strconv.Itoa(i), ""
			for n := range 20 {
				data := []byte(fmt.Sprint(i, n))
				it, err := c.src.Put(yggsync.Item{Key: key, Size: int64(len(data)), Modified: at}, bytes.NewReader(data), stamp)
				if err != nil {
					c.Error(err)
					return
				}
				stamp = it.Stamp
				if _, err := c.src.List(context.Background()); err != nil {
					c.Error(err)
				}
				if got, err := c.src.Stat(key); err != nil || !same(got, it) {
					c.Errorf("Stat gives %+v (%v), Put gave %+v", got, err, it)
				}
			}
		})
	}
	wg.Wait()
	if all, err := c.src.List(context.Background()); err != nil || len(all) != 8 {
		c.Fatalf("eight are there, List gives %v (%v)", all, err)
	}
}

func staged(c *check) {
	src, ok := c.src.(yggsync.Stager)
	if !ok {
		c.Skip("not a Stager")
	}
	one := c.put("a", "one", "")
	data := []byte(noise(c.max))
	it := yggsync.Item{Key: "a", Size: int64(len(data)), Modified: at}
	stage := func() yggsync.Staged {
		c.Helper()
		f, err := src.Stage(it, "id", "a")
		if err == nil {
			err = f.Truncate(it.Size)
		}
		if err != nil {
			c.Fatal(err)
		}
		return f
	}
	write := func(f yggsync.Staged, from, to int) {
		c.Helper()
		if _, err := f.WriteAt(data[from:to], int64(from)); err != nil {
			c.Fatal(err)
		}
	}
	half := len(data) / 2
	f := stage()
	write(f, 0, half)
	if err := f.Close(); err != nil {
		c.Fatal(err)
	}
	c.has(one, "one")
	f = stage()
	b := make([]byte, half)
	if _, err := f.ReadAt(b, 0); err != nil || !bytes.Equal(b, data[:half]) {
		c.Fatalf("what came before the connection was cut is not there: %v", err)
	}
	write(f, half, len(data))
	if _, err := src.PutStaged(it, f, "another"); !errors.Is(err, yggsync.ErrChanged) {
		c.Fatalf("PutStaged over a Stamp that is not there: %v, not ErrChanged", err)
	}
	got, err := src.PutStaged(it, f, one.Stamp)
	if err != nil {
		c.Fatal(err)
	}
	_ = f.Remove()
	_ = f.Close()
	c.has(got, string(data))
	f = stage()
	if err := f.Remove(); err != nil {
		c.Fatal(err)
	}
	c.has(got, string(data))
}

// synced has two of the sources be kept the same by the core.
func synced(c *check, other yggsync.Source) {
	a, b := newNode(c, "a", c.src), newNode(c, "b", other)
	for _, err := range []error{a.Add(b.Address()), b.Add(a.Address())} {
		if err != nil {
			c.Fatal(err)
		}
	}
	x := c.put("x", noise(c.max), "")
	c.put("y", "y", "")
	exchange(c, a, b)
	if err := c.src.Remove("x", x.Stamp); err != nil {
		c.Fatal(err)
	}
	if _, err := other.Put(yggsync.Item{Key: "z", Size: 1, Modified: at}, bytes.NewReader([]byte("z")), ""); err != nil {
		c.Fatal(err)
	}
	exchange(c, a, b)
	exchange(c, a, b)
	of := func(src yggsync.Source) map[string]string {
		all, err := src.List(context.Background())
		if err != nil {
			c.Fatal(err)
		}
		out := map[string]string{}
		for _, it := range all {
			out[it.Key] = (&check{T: c.T, src: src, max: c.max}).read(it.Key)
		}
		return out
	}
	want := map[string]string{"y": "y", "z": "z"}
	if x, y := of(c.src), of(other); !maps.Equal(x, want) || !maps.Equal(y, want) {
		c.Fatalf("two sources synced have %v and %v", x, y)
	}
	for _, n := range []*yggsync.Node{a, b} {
		if err := n.Verify(context.Background()); err != nil {
			c.Fatal(err)
		}
	}
}

// Node is a node of yggsync for a test, with no network (Exchange).
func Node(t *testing.T, name string) *yggsync.Node {
	t.Helper()
	return NodeIn(t, name, t.TempDir())
}

// NodeIn is Node with its folder.
func NodeIn(t *testing.T, name, dir string) *yggsync.Node {
	t.Helper()
	seed := sha256.Sum256([]byte(name))
	key := ed25519.NewKeyFromSeed(seed[:])
	n, err := yggsync.Open(yggsync.Config{
		Dir: dir, Key: key, Address: yggsync.AddressOf(key.Public().(ed25519.PublicKey)),
		OnError: func(collection, key string, err error) { t.Logf("%s: %s: %s: %v", name, collection, key, err) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	return n
}

// Exchange has two nodes, each Added to the other, take from each other what
// they lack.
func Exchange(t *testing.T, a, b *yggsync.Node) {
	t.Helper()
	x, y := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	sa, sb := a.Connect(ctx, x, b.Address()), b.Connect(ctx, y, a.Address())
	defer sb.Close()
	defer sa.Close()
	if err := sa.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	// What a settled of the two is news to b.
	if err := sb.Pull(ctx); err != nil {
		t.Fatal(err)
	}
}

func newNode(c *check, name string, src yggsync.Source) *yggsync.Node {
	n := Node(c.T, name)
	if err := n.Share("test", src, yggsync.Options{}); err != nil {
		c.Fatal(err)
	}
	return n
}

func exchange(c *check, a, b *yggsync.Node) {
	c.Helper()
	for _, n := range []*yggsync.Node{a, b} {
		if err := n.Scan(context.Background(), "test"); err != nil {
			c.Fatal(err)
		}
	}
	Exchange(c.T, a, b)
}

func noise(n int) string {
	out := make([]byte, 0, n+32)
	h := sha256.Sum256(nil)
	for len(out) < n {
		out = append(out, h[:]...)
		h = sha256.Sum256(h[:])
	}
	return string(out[:n])
}
