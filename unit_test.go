package yggsync

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestVersion(t *testing.T) {
	for _, c := range []struct {
		a, b Version
		want order
	}{
		{nil, nil, equal}, {Version{"a": 1}, Version{"a": 1}, equal}, {nil, Version{"a": 1}, older},
		{Version{"a": 2}, Version{"a": 1}, newer}, {Version{"a": 1}, Version{"b": 1}, concurrent},
		{Version{"a": 1, "b": 2}, Version{"a": 2, "b": 1}, concurrent}, {Version{"a": 1, "b": 0}, Version{"a": 1}, equal},
	} {
		if got := c.a.compare(c.b); got != c.want {
			t.Errorf("%v, %v: %v", c.a, c.b, got)
		}
	}
	v := Version{"a": 5}
	if b := v.bump("a", time.UnixMilli(3)); b["a"] != 6 || v["a"] != 5 { // the clock went back
		t.Error(b, v)
	}
	if b := v.bump("a", time.UnixMilli(100)); b["a"] != 100 {
		t.Error(b)
	}
	if b := v.bump("b", time.UnixMilli(-9)); b["b"] != 1 {
		t.Error(b)
	}
}

func TestBlocks(t *testing.T) {
	for size, n := range map[int64]int64{0: 0, 1: 1, minBlock: 1, minBlock + 1: 2, minBlock * maxBlocks: maxBlocks, minBlock*maxBlocks + 1: maxBlocks/2 + 1, maxSize: maxBlocks} {
		if got := blockCount(size); got != n {
			t.Errorf("%d bytes: %d blocks, not %d", size, got, n)
		}
	}
	if _, err := hashBlocks(strings.NewReader("short"), 10); err == nil {
		t.Error("an item shorter than it says passed")
	}
}

func TestConflictKey(t *testing.T) {
	r := Record{Modified: 1_800_000_000_000, Blocks: make([]byte, hashSize), Size: 1}
	id := r.id()[:8]
	for key, want := range map[string]string{
		"a/b.txt":  "a/b.conflict-20270115-080000-" + id + ".txt",
		".profile": ".profile.conflict-20270115-080000-" + id,
		"d.x/name": "d.x/name.conflict-20270115-080000-" + id,
	} {
		r.Key = key
		if got := conflictKey(&r); got != want {
			t.Errorf("%s: %s, not %s", key, got, want)
		}
	}
}

// pair is two ends of the protocol; the far one is spoken to by hand.
func pair(t *testing.T, handle func(context.Context, string, json.RawMessage) (any, error)) (near *rpc, far net.Conn, ended chan error) {
	x, y := net.Pipe()
	near = newRPC(x)
	near.handle = handle
	ended = make(chan error, 1)
	go func() { ended <- near.run(context.Background()) }()
	t.Cleanup(func() { y.Close() })
	return near, y, ended
}

func frame(kind byte, data string) []byte {
	b := binary.BigEndian.AppendUint32([]byte{kind}, uint32(len(data)))
	return append(b, data...)
}

func readFrame(t *testing.T, c net.Conn) (byte, string) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	var h [5]byte
	if _, err := io.ReadFull(c, h[:]); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, binary.BigEndian.Uint32(h[1:]))
	if _, err := io.ReadFull(c, b); err != nil {
		t.Fatal(err)
	}
	return h[0], string(b)
}

func TestWire(t *testing.T) {
	_, far, _ := pair(t, func(_ context.Context, method string, _ json.RawMessage) (any, error) {
		switch method {
		case "bytes":
			return []byte("raw"), nil
		case "secret":
			return nil, errors.New("open /Users/someone: denied")
		case "gone":
			return nil, errGone
		}
		return map[string]int{"n": 1}, nil
	})
	for ask, want := range map[string]string{
		`{"jsonrpc":"2.0","id":7,"method":"json"}`:   `{"jsonrpc":"2.0","id":7,"result":{"n":1}}`,
		`{"jsonrpc":"2.0","id":7,"method":"bytes"}`:  "\x00\x00\x00\x00\x00\x00\x00\x07raw",
		`{"jsonrpc":"2.0","id":7,"method":"gone"}`:   `{"jsonrpc":"2.0","id":7,"error":{"code":2,"message":"gone"}}`,
		`{"jsonrpc":"2.0","id":7,"method":"secret"}`: `{"jsonrpc":"2.0","id":7,"error":{"code":1,"message":"failed"}}`,
	} {
		// A frame of a kind not known yet, and an answer to nothing, are
		// passed over.
		for _, f := range [][]byte{frame(9, "later"), frame(frameJSON, `{"jsonrpc":"2.0","id":99,"result":1}`), frame(frameJSON, ask)} {
			if _, err := far.Write(f); err != nil {
				t.Fatal(err)
			}
		}
		if _, got := readFrame(t, far); got != want {
			t.Errorf("%s: %q", ask, got)
		}
	}
}

func TestWireBroken(t *testing.T) {
	for name, bad := range map[string][]byte{
		"too long": {frameJSON, 0xff, 0xff, 0xff, 0xff}, "not JSON": frame(frameJSON, "{"), "cut short": frame(frameBytes, "1234"),
	} {
		near, far, ended := pair(t, nil)
		answered := make(chan error, 1)
		go func() {
			_, err := near.call(context.Background(), "x", nil)
			answered <- err
		}()
		readFrame(t, far)
		if _, err := far.Write(bad); err != nil {
			t.Fatal(err)
		}
		if <-ended == nil || <-answered == nil {
			t.Errorf("%s: went on", name)
		}
		if _, err := near.call(context.Background(), "x", nil); err == nil {
			t.Errorf("%s: a call after the end", name)
		}
	}
}

func TestOtherProtocol(t *testing.T) {
	a := newDevice(t, "A", Options{})
	peer := addr(9)
	if err := a.Add(peer); err != nil {
		t.Fatal(err)
	}
	x, y := net.Pipe()
	defer y.Close()
	s := a.Connect(t.Context(), x, peer)
	if _, err := s.answer(t.Context(), "hello", json.RawMessage(`{"proto":2}`)); err == nil {
		t.Error("protocol 2 was answered")
	}
	ended := make(chan error, 1)
	go func() { ended <- s.Run(t.Context()) }()
	readFrame(t, y)
	if _, err := y.Write(frame(frameJSON, `{"jsonrpc":"2.0","id":1,"result":{"proto":2}}`)); err != nil {
		t.Fatal(err)
	}
	var e *rpcError
	if err := <-ended; !errors.As(err, &e) || e.Code != codeProto {
		t.Fatal(err)
	}
}

// What a peer may ask for, and no more.
func TestAnswers(t *testing.T) {
	a := newDevice(t, "A", Options{})
	a.put("x", "12345")
	c := a.collection("c")
	id := c.idx.entries["x"].id()
	for _, bad := range []getAsk{
		{Key: "y", ID: id, Size: 1}, {Key: "x", ID: "other", Size: 1}, {Key: "x", ID: id}, {Key: "x", ID: id, From: -1, Size: 1},
		{Key: "x", ID: id, From: 3, Size: 3}, {Key: "x", ID: id, Size: pieceSize + 1}, {Key: "x", ID: id, From: 1 << 62, Size: 1 << 62},
	} {
		if b, err := c.piece(bad); err == nil {
			t.Errorf("%+v: %q", bad, b)
		}
	}
	if b, err := c.piece(getAsk{Key: "x", ID: id, From: 1, Size: 3}); string(b) != "234" || err != nil {
		t.Errorf("%q, %v", b, err)
	}
	s := &Session{node: a.Node, peer: addr(9)}
	for method, params := range map[string]string{
		"index": `{"collection":"none"}`, "get": `{"collection":"none"}`, "hello": `[]`, "seen": `[]`, "nothing": `{}`,
	} {
		if _, err := s.answer(t.Context(), method, json.RawMessage(params)); err == nil {
			t.Errorf("%s %s was answered", method, params)
		}
	}
}

func TestErrors(t *testing.T) {
	a := newDevice(t, "A", Options{})
	if a.Scan(t.Context(), "none") == nil || a.Changed(t.Context(), "none", "x") == nil || a.Items("none") != nil || a.Status("none") != nil {
		t.Error("a collection not shared")
	}
	if a.Share("c", a.src, Options{}) == nil || a.Share("", a.src, Options{}) == nil {
		t.Error("shared twice, or with no name")
	}
	a.src.write("x", "1", a.clock())
	if err := a.Changed(t.Context(), "c", "x"); err != nil {
		t.Fatal(err)
	}
	if it := a.Items("c"); len(it) != 1 || it[0].Key != "x" || it[0].Size != 1 {
		t.Error(it)
	}
	// A list that cannot be had deletes nothing.
	a.src.noList = errors.New("the disk is not there")
	if err := a.Scan(t.Context(), "c"); !errors.Is(err, a.src.noList) || len(a.Items("c")) != 1 {
		t.Error(err, a.Items("c"))
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := a.Changed(ctx, "c", "x"); !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
}

// Meta travels, and a change of it alone is a change.
func TestMeta(t *testing.T) {
	a, b := newDevice(t, "A", Options{}), newDevice(t, "B", Options{})
	put := func(meta string) {
		a.src.mu.Lock()
		a.src.writeLocked(Item{Key: "x", Meta: meta, Modified: a.clock().UnixMilli()}, []byte("1"))
		a.src.mu.Unlock()
		a.scan()
		mustMeet(t, a, b)
		if got := b.src.all()["x"]; got != meta+"|1" {
			t.Fatalf("%q, not %s", got, meta)
		}
	}
	put("")
	put("executable")
}

// A merge that fails leaves it to Conflict.
func TestMergeFails(t *testing.T) {
	o := Options{Merge: func(string, []byte, []byte, []byte) ([]byte, error) { return nil, errors.New("not words") }}
	a, b := newDevice(t, "A", o), newDevice(t, "B", o)
	a.put("x", "a")
	b.put("x", "b")
	settle(t, []*device{a, b})
	if n := len(a.src.all()); n != 2 {
		t.Fatal(a.src.all())
	}
}

// Many old lines are written away as the index goes on.
func TestIndexCompacts(t *testing.T) {
	a := newDevice(t, "A", Options{})
	for i := range 1100 {
		a.put("x", strings.Repeat("x", i))
	}
	if n := a.collection("c").idx.lines; n > 1010 {
		t.Fatal(n, "lines of one item")
	}
	a.restart()
	if it := a.Items("c"); len(it) != 1 || it[0].Size != 1099 {
		t.Fatal(it)
	}
}

func TestIndexWriteFails(t *testing.T) {
	a := newDevice(t, "A", Options{})
	x := a.collection("c").idx
	a.put("x", "1")
	x.f.Close()
	a.src.write("y", "2", a.clock())
	if err := a.Scan(t.Context(), "c"); err != nil { // written anew
		t.Fatal(err)
	}
	a.restart()
	if len(a.Items("c")) != 2 {
		t.Fatal(a.Items("c"))
	}
}

func FuzzFrames(f *testing.F) {
	f.Add(frame(frameJSON, `{"jsonrpc":"2.0","id":1,"method":"hello","params":{"proto":1}}`))
	f.Add(frame(frameBytes, "12345678x"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4 && binary.BigEndian.Uint32(data[1:]) > 1<<20 {
			return // only waits for more
		}
		x, y := net.Pipe()
		r := newRPC(x)
		r.handle = func(context.Context, string, json.RawMessage) (any, error) { return nil, nil }
		go func() {
			_, _ = io.Copy(io.Discard, y)
		}()
		go func() {
			_, _ = io.Copy(y, bytes.NewReader(data))
			y.Close()
		}()
		_ = r.run(context.Background())
	})
}
