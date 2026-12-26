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
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/svanichkin/yggsync/internal/disk"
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
	mu     sync.Mutex
	path   string
	key    ed25519.PrivateKey
	f      *os.File // nil after an error of trim's: openLocked
	closed bool
	n      uint64
	last   string     // the hash of the last entry
	hashes [][32]byte // of the entries there are, up to the last
	dirty  bool
	seqs   map[string]uint64 // by collection, the last one there is
	read   int               // by so many just now (events)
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
	size, err := wholeLines(path)
	if err != nil {
		return nil, nil, err
	}
	var in io.Reader = bytes.NewReader(nil)
	if size > 0 { // read as it goes: it may be long
		f, err := os.Open(path)
		if err != nil {
			return nil, nil, err
		}
		defer f.Close()
		in = f
	}
	// Each entry has the hash of the one before: the signature of the last one
	// is of them all. (History looks at each.)
	for e, err := range readEvents(in, key.Public().(ed25519.PublicKey), false) {
		if err != nil {
			if _, damaged := errors.AsType[*fs.PathError](err); damaged { // the disk's: nothing is known of what is there
				return nil, nil, err
			}
			if f, ok := in.(*os.File); ok { // Windows gives no other name to one that is open
				f.Close()
			}
			aside := fmt.Sprintf("%s.damaged-%d", path, time.Now().UnixMilli())
			if err := os.Rename(path, aside); err != nil {
				return nil, nil, err
			}
			damage = fmt.Errorf("the journal is damaged, put aside as %s: %w", aside, err)
			j.n, j.last, j.hashes = 0, "", nil
			clear(j.seqs)
			break
		}
		j.n, j.last = e.N, e.hash
		j.hashes = append(j.hashes, rawHash(e.hash))
		j.seqs[e.Change.Collection] = max(j.seqs[e.Change.Collection], e.Seq)
	}
	if j.f, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600); err == nil && size == 0 {
		disk.SyncDir(filepath.Dir(path))
	}
	return j, damage, err
}

// wholeLines is the length of the file up to its last line's end (0: there is
// none). What is after it is cut off: the power was gone as it was written.
func wholeLines(path string) (int64, error) {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, err
	}
	end, b := size, make([]byte, 64<<10)
	for end > 0 {
		from := max(0, end-int64(len(b)))
		part := b[:end-from]
		if _, err := f.ReadAt(part, from); err != nil {
			return 0, err
		}
		if i := bytes.LastIndexByte(part, '\n'); i >= 0 {
			end = from + int64(i) + 1
			break
		}
		end = from
	}
	if end == size {
		return end, nil
	}
	f.Close()
	return end, os.Truncate(path, end)
}

type readEvent struct {
	Event
	hash string
	size int // of its line
}

func rawHash(s string) (h [32]byte) {
	_, _ = hex.Decode(h[:], []byte(s)) // of our own making
	return h
}

// readEvents checks each entry as it goes; not each: that they follow one
// another, and the signature of the last.
func readEvents(r io.Reader, key ed25519.PublicKey, each bool) iter.Seq2[readEvent, error] {
	return func(yield func(readEvent, error) bool) {
		var was *readEvent
		for b := bufio.NewReader(r); ; {
			text, err := b.ReadBytes('\n')
			if err == io.EOF && len(text) == 0 {
				return
			}
			_, end := b.Peek(1)
			signed := each || end != nil
			var l journalLine
			e := readEvent{size: len(text)}
			if err == nil {
				err = json.Unmarshal(text, &l)
			}
			if err == nil {
				err = json.Unmarshal(l.Event, &e.Event)
			}
			switch {
			case err != nil:
			case signed && !ed25519.Verify(key, l.Event, l.Sig):
				err = fmt.Errorf("entry %d is not signed by this device", e.N)
			case was != nil && (e.N != was.N+1 || e.Prev != was.hash):
				err = fmt.Errorf("entry %d does not follow entry %d", e.N, was.N)
			default:
				if signed && !e.Change.signed() {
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
	if err := j.openLocked(); err != nil {
		return err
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
	j.hashes = append(j.hashes, rawHash(j.last))
	j.seqs[e.Change.Collection] = max(j.seqs[e.Change.Collection], e.Seq)
	return nil
}

// openLocked opens the file again, if it could not be after a trim.
func (j *journal) openLocked() (err error) {
	switch {
	case j.closed:
		return errors.New("yggsync: the journal is closed")
	case j.f == nil:
		var f *os.File
		if f, err = os.OpenFile(j.path, os.O_WRONLY|os.O_APPEND, 0o600); err == nil {
			j.f = f
		}
	}
	return err
}

func (j *journal) seq(collection string) uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.seqs[collection]
}

func (j *journal) collections() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Sorted(maps.Keys(j.seqs))
}

func (j *journal) flush() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.dirty || j.closed {
		return nil
	}
	if err := j.openLocked(); err != nil {
		return err
	}
	if err := disk.Sync(j.f); err != nil {
		return err
	}
	j.dirty = false
	return nil
}

func (j *journal) close() error {
	err := j.flush()
	j.mu.Lock()
	defer j.mu.Unlock()
	j.closed = true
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
		f, err := os.Open(j.path)
		var size int64
		if err == nil {
			if size, err = f.Seek(0, io.SeekEnd); err == nil {
				j.read++
			} else {
				f.Close()
			}
		}
		j.mu.Unlock()
		if err != nil {
			yield(readEvent{}, err)
			return
		}
		defer func() {
			f.Close()
			j.mu.Lock()
			j.read--
			j.mu.Unlock()
		}()
		readEvents(io.NewSectionReader(f, 0, size), j.key.Public().(ed25519.PublicKey), true)(yield)
	}
}

// trim drops the entries from the start as long as each is done with. The
// last one always stays: the next goes on from it.
func (j *journal) trim(done func(*Event) bool) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.read > 0 && runtime.GOOS == "windows" {
		return nil // it replaces no file that is open: the next time
	}
	in, err := os.Open(j.path)
	if err != nil {
		return err
	}
	defer in.Close()
	cut, entries := int64(0), 0
	for e, err := range readEvents(in, j.key.Public().(ed25519.PublicKey), false) {
		if err != nil {
			return err
		}
		if e.N == j.n || !done(&e.Event) {
			break
		}
		cut += int64(e.size)
		entries++
	}
	if cut == 0 || j.closed {
		return nil
	}
	if j.f != nil {
		j.f.Close()
		j.f = nil
	}
	if _, err = in.Seek(cut, io.SeekStart); err == nil {
		err = disk.WriteFrom(j.path, in, func() { in.Close() })
	}
	if err == nil {
		j.hashes = slices.Clone(j.hashes[entries:])
	}
	return errors.Join(err, j.openLocked())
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
// comes, to this device or another, or is taken out. So it is with a collection
// that is not shared now, as when it was the last time, until it is given up
// (Forget). Serve trims by itself. With the list of the devices lost it does nothing
// until all of it is given again (SetDevices). Close waits for its end.
func (n *Node) Trim() error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return ErrClosed
	}
	n.inDir.Add(1)
	defer n.inDir.Done()
	cols, lost := maps.Clone(n.cols), n.self.Lost
	n.mu.Unlock()
	n.dropParts()
	devices := n.Devices()
	if lost {
		return nil
	}
	before := n.now().Add(-n.cfg.Keep).UnixMilli()
	have, err := n.haveApart(cols, devices) // by collection: what all the devices have
	if err != nil {
		return err
	}
	var errs []error
	for name, c := range cols {
		c.mu.Lock()
		if have[name] = c.idx.had(devices...); c.closed {
			have[name] = 0 // the next time
		} else {
			errs = append(errs, n.forgetLocked(c, have[name], before))
		}
		c.unlock()
	}
	errs = append(errs, n.journal.trim(func(e *Event) bool {
		h, known := have[e.Change.Collection]
		return e.At < before && (!known || e.Seq <= h)
	}))
	// Of a collection given up nothing is left some day, and it needs no mark.
	n.mu.Lock()
	defer n.mu.Unlock()
	if left := n.journal.collections(); !n.closed {
		errs = append(errs, n.setForgottenLocked(slices.DeleteFunc(slices.Clone(n.self.Forgotten), func(s string) bool { return !slices.Contains(left, s) })))
	}
	return errors.Join(errs...)
}

// haveApart is what all the devices have of the collections that are in the
// journal and are not shared now, by their indexes. One with none has nothing to
// say it by: nothing of it goes, unless it was given up (Forget).
func (n *Node) haveApart(shared map[string]*collection, devices []string) (map[string]uint64, error) {
	n.mu.Lock()
	forgotten := n.self.Forgotten
	n.mu.Unlock()
	have := map[string]uint64{}
	for _, name := range n.journal.collections() {
		if shared[name] != nil {
			continue
		}
		path := n.indexPath(name)
		data, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			if !slices.Contains(forgotten, name) {
				have[name] = 0
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		have[name] = 0
		if x, whole := parseIndex(data, path, n.address); whole {
			have[name] = x.had(devices...)
		}
	}
	return have, nil
}

// Forget gives up a collection that is not to be shared here again: what is
// known of it is deleted, and its history is kept for its days alone, for
// nobody. The source is not touched. Shared again all the same, it is as one
// shared for the first time. It is to be Unshared before.
func (n *Node) Forget(name string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return ErrClosed
	}
	if n.cols[name] != nil {
		return fmt.Errorf("yggsync: %q is shared", name)
	}
	// Written down before the index goes: one that is only lost gives up nothing.
	if slices.Contains(n.journal.collections(), name) {
		if err := n.markForgottenLocked(name, true); err != nil {
			return err
		}
	}
	return errors.Join(n.clear("base", name), n.clear("tmp", name), n.clear("kv", name), ignore(os.Remove(n.indexPath(name)), fs.ErrNotExist))
}

// markForgottenLocked notes in device.json that a collection was given up, or
// that it is shared again.
func (n *Node) markForgottenLocked(name string, forgotten bool) error {
	all := slices.DeleteFunc(slices.Clone(n.self.Forgotten), func(s string) bool { return s == name })
	if forgotten {
		all = append(all, name)
	}
	return n.setForgottenLocked(all)
}

func (n *Node) setForgottenLocked(all []string) error {
	was, unsaved := n.self.Forgotten, n.unsaved
	if len(all) == len(was) {
		return nil
	}
	n.self.Forgotten = all
	err := n.saveLocked()
	if err != nil {
		n.self.Forgotten, n.unsaved = was, unsaved
	}
	return err
}

func (n *Node) indexPath(name string) string {
	return filepath.Join(n.cfg.Dir, "index", short(name)+".jsonl")
}

// forgetLocked drops the marks of what was deleted before, up to seq.
func (n *Node) forgetLocked(c *collection, seq uint64, before int64) error {
	gone := false
	for k, e := range c.idx.entries {
		if e.Deleted && e.Seq <= seq && e.Marked < before {
			for _, p := range e.Past {
				_ = os.Remove(n.basePath(c, k, p.ID))
			}
			c.idx.forget(k)
			gone = true
		}
	}
	if !gone {
		return nil
	}
	if err := c.idx.flush(); err != nil { // the items first
		return err
	}
	return c.idx.rewrite()
}
