package yggsync

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

// A frame is its kind (1 byte), its length (4 bytes, big endian) and that
// many bytes: a JSON-RPC 2.0 message, or a request's number (8 bytes) and
// the bytes it asked for.
const (
	frameJSON  = 0
	frameBytes = 1

	maxJSON     = 8 << 20  // the record of one item has up to 2048 hashes, a page about pageSize: far less
	maxBytes    = 1 << 20  // pieceSize, and the number
	maxHeld     = 16 << 20 // of a device's frames at once: with more its connection ends
	maxRequests = 1024     // of a device's at once: more are refused
	atOnce      = 32       // of a connection's answered at once

	callTime  = time.Minute
	writeTime = time.Minute
)

// list is a JSON array of a message. It takes many times the memory its text
// does when its elements are next to nothing: one whose elements are shorter than
// any true one is refused as it is read.
type list[T any] []T

const minElement = 64 // bytes: a signature alone is longer

func (l *list[T]) UnmarshalJSON(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	if t, err := d.Token(); err != nil || t != json.Delim('[') {
		return err // "null" is none
	}
	*l = nil
	for d.More() {
		var x T
		if err := d.Decode(&x); err != nil {
			return err
		}
		if *l = append(*l, x); int64(len(*l))*minElement > d.InputOffset() {
			return errors.New("a list of nothing")
		}
	}
	_, err := d.Token()
	return err
}

type message struct {
	RPC    string          `json:"jsonrpc"`
	ID     *uint64         `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string { return "yggsync: the peer: " + e.Message }

const (
	codeFailed = 1
	codeGone   = 2 // the content asked for is not there any more
	codeProto  = 3
	codeBusy   = 4
)

type reply struct {
	bytes []byte
	json  json.RawMessage
	err   error
}

// budget is what one device may have us hold, over all its connections.
type budget struct {
	mu       sync.Mutex
	bytes    int // of the frames being read, and of the requests not answered
	requests int
}

// take reports whether there is room for so much more, and has it taken.
func (b *budget) take(bytes, requests int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.bytes+bytes > maxHeld || b.requests+requests > maxRequests {
		return false
	}
	b.bytes += bytes
	b.requests += requests
	return true
}

func (b *budget) give(bytes, requests int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bytes -= bytes
	b.requests -= requests
}

// rpc is both sides' calls over one connection.
type rpc struct {
	conn   net.Conn
	budget *budget
	handle func(ctx context.Context, method string, params json.RawMessage) (any, error) // []byte goes as bytes

	writing sync.Mutex
	mu      sync.Mutex
	next    uint64
	waiting map[uint64]chan reply
	err     error // why it ended
}

func newRPC(conn net.Conn) *rpc {
	return &rpc{conn: conn, budget: &budget{}, waiting: map[uint64]chan reply{}}
}

func (r *rpc) write(kind byte, parts ...[]byte) error {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	b := make([]byte, 5, 5+n)
	b[0] = kind
	binary.BigEndian.PutUint32(b[1:], uint32(n))
	for _, p := range parts {
		b = append(b, p...)
	}
	r.writing.Lock()
	defer r.writing.Unlock()
	_ = r.conn.SetWriteDeadline(time.Now().Add(writeTime))
	_, err := r.conn.Write(b)
	if err != nil {
		r.conn.Close() // a frame cut short: nothing after it can be read
	}
	return err
}

func (r *rpc) send(m message) error {
	m.RPC = "2.0"
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return r.write(frameJSON, b)
}

func (r *rpc) notify(method string, params any) error {
	p, err := json.Marshal(params)
	if err != nil {
		return err
	}
	return r.send(message{Method: method, Params: p})
}

func (r *rpc) call(ctx context.Context, method string, params any) (reply, error) {
	return r.callFor(ctx, callTime, method, params)
}

// callFor waits so long at the most (0: for ever; the connection's keepalive
// sees to a peer gone).
func (r *rpc) callFor(ctx context.Context, limit time.Duration, method string, params any) (reply, error) {
	p, err := json.Marshal(params)
	if err != nil {
		return reply{}, err
	}
	ch := make(chan reply, 1)
	r.mu.Lock()
	if r.err != nil {
		r.mu.Unlock()
		return reply{}, r.err
	}
	r.next++
	id := r.next
	r.waiting[id] = ch
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.waiting, id)
		r.mu.Unlock()
	}()
	if err := r.send(message{ID: &id, Method: method, Params: p}); err != nil {
		return reply{}, err
	}
	if limit > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limit)
		defer cancel()
	}
	select {
	case a := <-ch:
		return a, a.err
	case <-ctx.Done():
		return reply{}, ctx.Err()
	}
}

// ask is a call answered with JSON.
func (r *rpc) ask(ctx context.Context, method string, params, result any) error {
	a, err := r.call(ctx, method, params)
	if err != nil {
		return err
	}
	return json.Unmarshal(a.json, result)
}

// run reads the connection until it ends.
func (r *rpc) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var answering sync.WaitGroup
	err := r.read(ctx, &answering)
	r.conn.Close()
	cancel()
	r.mu.Lock()
	r.err = fmt.Errorf("yggsync: the connection ended: %w", err)
	for _, ch := range r.waiting {
		select {
		case ch <- reply{err: r.err}:
		default:
		}
	}
	r.mu.Unlock()
	answering.Wait()
	return err
}

func (r *rpc) read(ctx context.Context, answering *sync.WaitGroup) error {
	var refused chan uint64
	working := make(chan struct{}, atOnce)
	var head [5]byte
	for {
		if _, err := io.ReadFull(r.conn, head[:]); err != nil {
			return err
		}
		n := binary.BigEndian.Uint32(head[1:])
		if n > maxJSON || head[0] == frameBytes && n > maxBytes {
			return errors.New("a frame too long")
		}
		size := int(n)
		if !r.budget.take(size, 0) {
			return errors.New("the device sends more than it may")
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(r.conn, b); err != nil {
			r.budget.give(size, 0)
			return err
		}
		if head[0] != frameJSON {
			r.budget.give(size, 0)
		}
		switch head[0] {
		case frameBytes:
			if n < 8 {
				return errors.New("a frame cut short")
			}
			r.answered(binary.BigEndian.Uint64(b), reply{bytes: b[8:]})
			continue
		case frameJSON:
		default:
			continue // of a later protocol
		}
		var m message
		if err := json.Unmarshal(b, &m); err != nil {
			r.budget.give(size, 0)
			return err
		}
		if m.Method == "" {
			r.budget.give(size, 0)
			if m.ID != nil {
				a := reply{json: m.Result}
				if m.Error != nil {
					a.err = m.Error
				}
				r.answered(*m.ID, a)
			}
			continue
		}
		// The reader never waits for an answer to be written: with both
		// sides' readers waiting so, neither would go on.
		if !r.budget.take(0, 1) {
			r.budget.give(size, 0)
			if m.ID == nil {
				continue
			}
			if refused == nil {
				refused = make(chan uint64, maxRequests)
				answering.Go(func() { r.refuseAll(ctx, refused) })
			}
			select {
			case refused <- *m.ID:
			default:
				return errors.New("the peer asks on and does not read the answers")
			}
			continue
		}
		answering.Go(func() {
			defer r.budget.give(size, 1)
			working <- struct{}{}
			defer func() { <-working }()
			res, err := r.handle(ctx, m.Method, m.Params)
			if m.ID == nil {
				return
			}
			if err != nil {
				r.refuse(*m.ID, err)
				return
			}
			if data, ok := res.([]byte); ok {
				_ = r.write(frameBytes, binary.BigEndian.AppendUint64(nil, *m.ID), data)
				return
			}
			raw, err := json.Marshal(res)
			if err != nil {
				r.refuse(*m.ID, err)
				return
			}
			_ = r.send(message{ID: m.ID, Result: raw})
		})
	}
}

// refuseAll says that there were too many, one by one.
func (r *rpc) refuseAll(ctx context.Context, ids <-chan uint64) {
	for {
		select {
		case id := <-ids:
			r.refuse(id, &rpcError{codeBusy, "too many requests"})
		case <-ctx.Done():
			return
		}
	}
}

func (r *rpc) refuse(id uint64, err error) {
	e, ok := errors.AsType[*rpcError](err)
	if !ok {
		e = &rpcError{codeFailed, "failed"} // why is ours: it may tell of our disk
	}
	_ = r.send(message{ID: &id, Error: e})
}

func (r *rpc) answered(id uint64, a reply) {
	r.mu.Lock()
	ch := r.waiting[id]
	r.mu.Unlock()
	if ch != nil {
		select {
		case ch <- a:
		default: // answered twice
		}
	}
}
