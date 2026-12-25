package yggsync

import (
	"bufio"
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"sync"
	"time"
)

// What an Event tells of.
const (
	EventChanged = "changed" // changed or deleted on this device
	EventTaken   = "taken"   // another device's change, put here as it was
	EventSettled = "settled" // changed on two devices apart, and settled here
)

// Event is one entry of the journal: an item came to be another here.
type Event struct {
	N    uint64 `json:"n"`
	Prev string `json:"prev"` // the hash of the entry before
	At   int64  `json:"at"`   // Unix milliseconds
	What string `json:"what"`
	Peer string `json:"peer,omitempty"` // the device it came from, not always the one that made it
	Seq  uint64 `json:"seq"`            // of the collection's index
	// Told: that the change was signed with its device's key, we have only
	// other devices' word, not its own. Never with the nodes' own keys
	// (Config.Key).
	Told   bool   `json:"told,omitempty"`
	Change Signed `json:"change"`
}

// journal is all that was synced on this device, in a file. Each entry has
// the hash of the one before and the device's signature: one changed, put
// in or taken out of the middle shows. The device itself holds the key and
// could write its whole journal anew; the changes other devices signed it
// could not.
type journal struct {
	mu    sync.Mutex
	path  string
	key   ed25519.PrivateKey
	f     *os.File
	n     uint64
	last  string // the hash of the last entry
	dirty bool
	seqs  map[string]uint64 // by collection, the last one there was at the opening
}

type journalLine struct {
	Event json.RawMessage `json:"event"`
	Sig   []byte          `json:"sig"`
}

func hashOf(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// openJournal gives, besides an error that stops it, damage: why the
// journal there was put aside and a new one begun.
func openJournal(path string, key ed25519.PrivateKey) (j *journal, damage, err error) {
	j = &journal{path: path, key: key, seqs: map[string]uint64{}}
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, nil, err
	}
	// A last line cut short is the power gone while it was written.
	if i := bytes.LastIndexByte(data, '\n') + 1; i < len(data) {
		data = data[:i]
		if err := os.Truncate(path, int64(i)); err != nil {
			return nil, nil, err
		}
	}
	for e, err := range readEvents(bytes.NewReader(data), key.Public().(ed25519.PublicKey)) {
		if err != nil {
			aside := fmt.Sprintf("%s.damaged-%d", path, time.Now().UnixMilli())
			if err := os.Rename(path, aside); err != nil {
				return nil, nil, err
			}
			damage = fmt.Errorf("the journal is damaged, put aside as %s: %w", aside, err)
			j.n, j.last = 0, ""
			break
		}
		j.n, j.last = e.N, e.hash
		j.seqs[e.Change.Collection] = max(j.seqs[e.Change.Collection], e.Seq)
	}
	j.f, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	return j, damage, err
}

type readEvent struct {
	Event
	hash string
	line []byte
}

// readEvents checks each entry as it goes.
func readEvents(r io.Reader, key ed25519.PublicKey) iter.Seq2[readEvent, error] {
	return func(yield func(readEvent, error) bool) {
		var was *readEvent
		for b := bufio.NewReader(r); ; {
			text, err := b.ReadBytes('\n')
			if err == io.EOF && len(text) == 0 {
				return
			}
			var l journalLine
			e := readEvent{line: text}
			if err == nil {
				err = json.Unmarshal(text, &l)
			}
			if err == nil {
				err = json.Unmarshal(l.Event, &e.Event)
			}
			switch {
			case err != nil:
			case !ed25519.Verify(key, l.Event, l.Sig):
				err = fmt.Errorf("entry %d is not signed by this device", e.N)
			case was != nil && (e.N != was.N+1 || e.Prev != was.hash):
				err = fmt.Errorf("entry %d does not follow entry %d", e.N, was.N)
			default:
				if !e.Change.signed() {
					err = fmt.Errorf("entry %d has a change not signed", e.N)
				}
			}
			if err != nil {
				yield(readEvent{}, err)
				return
			}
			e.hash = hashOf(l.Event)
			if !yield(e, nil) {
				return
			}
			was = &e
		}
	}
}

func (j *journal) add(e Event) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f == nil {
		return errors.New("yggsync: the journal is closed")
	}
	e.N, e.Prev = j.n+1, j.last
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	l, err := json.Marshal(journalLine{Event: b, Sig: ed25519.Sign(j.key, b)})
	if err != nil {
		return err
	}
	at, err := j.f.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if _, err := j.f.Write(append(l, '\n')); err != nil {
		_ = j.f.Truncate(at) // no half of a line under the next one
		return err
	}
	j.n, j.last, j.dirty = e.N, hashOf(b), true
	return nil
}

func (j *journal) flush() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.dirty || j.f == nil {
		return nil
	}
	if err := syncFile(j.f); err != nil {
		return err
	}
	j.dirty = false
	return nil
}

func (j *journal) close() error {
	err := j.flush()
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f != nil {
		err = errors.Join(err, j.f.Close())
		j.f = nil
	}
	return err
}

// events are read from the file as it is at the start.
func (j *journal) events() iter.Seq2[readEvent, error] {
	return func(yield func(readEvent, error) bool) {
		j.mu.Lock()
		data, err := os.ReadFile(j.path)
		j.mu.Unlock()
		if err != nil {
			yield(readEvent{}, err)
			return
		}
		readEvents(bytes.NewReader(data), j.key.Public().(ed25519.PublicKey))(yield)
	}
}

// trim drops the entries from the start as long as each is done with. The
// last one always stays: the next goes on from it.
func (j *journal) trim(done func(*Event) bool) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	data, err := os.ReadFile(j.path)
	if err != nil {
		return err
	}
	cut := 0
	for e, err := range readEvents(bytes.NewReader(data), j.key.Public().(ed25519.PublicKey)) {
		if err != nil {
			return err
		}
		if e.N == j.n || !done(&e.Event) {
			break
		}
		cut += len(e.line)
	}
	if cut == 0 || j.f == nil {
		return nil
	}
	j.f.Close()
	j.f = nil
	err = writeFile(j.path, data[cut:])
	f, err2 := os.OpenFile(j.path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err2 == nil {
		j.f = f
	}
	return errors.Join(err, err2)
}

// History is the journal, the oldest first. An error, the last thing given,
// is where it was tampered with or damaged.
func (n *Node) History() iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		for e, err := range n.journal.events() {
			if !yield(e.Event, err) {
				return
			}
		}
	}
}

// Trim forgets the history older than Config.Keep that every one of the
// devices (Add) has: the journal's entries, and the marks of
// items deleted. The device longest away (Status) holds it all until it
// comes, to this device or another, or is taken out. Serve trims by itself.
func (n *Node) Trim() error {
	devices := n.Devices()
	n.mu.Lock()
	cols := map[string]*collection{}
	for name, c := range n.cols {
		cols[name] = c
	}
	n.mu.Unlock()
	before := n.now().Add(-n.cfg.Keep).UnixMilli()
	have := map[string]uint64{} // by collection: what all the devices have
	var errs []error
	for name, c := range cols {
		c.mu.Lock()
		have[name] = c.idx.had(devices...)
		errs = append(errs, n.forgetLocked(c, have[name], before))
		c.mu.Unlock()
	}
	errs = append(errs, n.journal.trim(func(e *Event) bool {
		h, shared := have[e.Change.Collection]
		return e.At < before && (!shared || e.Seq <= h)
	}))
	return errors.Join(errs...)
}

// forgetLocked drops the marks of what was deleted before, up to seq.
func (n *Node) forgetLocked(c *collection, seq uint64, before int64) error {
	gone := false
	for k, e := range c.idx.entries {
		if e.Deleted && e.Seq <= seq && e.Marked < before {
			for _, p := range e.Past {
				_ = os.Remove(n.basePath(c, k, p.ID))
			}
			delete(c.idx.entries, k)
			gone = true
		}
	}
	if !gone {
		return nil
	}
	return c.idx.rewrite()
}
