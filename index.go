package yggsync

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"slices"
	"sort"
	"time"

	"github.com/svanichkin/yggsync/internal/disk"
)

// entry is a record as this device keeps it.
type entry struct {
	Record
	Stamp string `json:"stamp,omitempty"`
	Own   bool   `json:"own,omitempty"` // changed here, not taken from another device
	// Ignored: a rule of the source's keeps it out for now (ErrIgnored): the
	// others are not told of it.
	Ignored bool   `json:"ignored,omitempty"`
	Past    []past `json:"past,omitempty"`
	// Marked is when this device came to it, Unix milliseconds.
	Marked int64 `json:"marked,omitempty"`

	from string // the peer it came from
}

// past is a content an item had that other devices may know: what a merge
// may start from.
type past struct {
	Version Version `json:"version"`
	ID      string  `json:"id"`
}

// cursor is how far a peer's index was read.
type cursor struct {
	Epoch string `json:"epoch"`
	After uint64 `json:"after"`
}

// line is one line of the index's file: one of its fields.
type line struct {
	Epoch  string  `json:"epoch,omitempty"`
	Seq    uint64  `json:"seq,omitempty"`    // with Epoch: those up to it were given out
	Writer string  `json:"writer,omitempty"` // with Epoch
	Looked bool    `json:"looked,omitempty"`
	Seen   *Seen   `json:"seen,omitempty"` // with Peer: whose it is
	Shown  uint64  `json:"shown,omitempty"`
	Peer   string  `json:"peer,omitempty"`
	Cursor *cursor `json:"cursor,omitempty"`
	Entry  *entry  `json:"entry,omitempty"`
	Drop   string  `json:"drop,omitempty"` // the key of an entry there is no more
	Lack   *lack   `json:"lack,omitempty"`
	Unread string  `json:"unread,omitempty"` // a key of index.unread
	Read   string  `json:"read,omitempty"`   // one no more in it
	Forgot uint64  `json:"forgot,omitempty"`
}

// lack is of an item the others have and this device does not keep.
type lack struct {
	Key string `json:"key"`
	Why string `json:"why,omitempty"` // "": it does by now
}

const (
	lackIgnored = "ignored"
	lackRefused = "refused"
	lackDamaged = "damaged" // to be taken again (Mend)
)

type place struct {
	seq uint64
	key string
}

// index is a collection's entries, in memory and in a file that is only
// added to (the last line of a key counts) and now and then written anew.
//
// Lines not yet synced to the disk may be lost with the power: they are
// synced before another device sees them, and what is lost is found again
// by the next scan. A line damaged cuts the file there, and the index gets a
// new epoch: the peers read it from its start.
type index struct {
	path    string
	self    string // this device
	f       *os.File
	lines   int
	dirty   bool
	failed  error // a write that failed: the file is not to be trusted on
	epoch   string
	writer  string // this device in the versions it gives
	looked  bool   // the source was looked through since the epoch began
	seq     uint64
	shown   uint64 // the last seq another device was told of
	entries map[string]*entry
	order   []place // by seq; one whose entry has another seq is out of date
	cursors map[string]cursor
	seen    map[string]Seen // by device, this one too
	forgot  uint64          // the last number this writer gave of what is in no entry any more
	unread  map[string]bool // what the first look could not read: how old it is, is not known either
	fresh   bool            // the epoch began with this opening
	lacks   map[string]string
	first   map[string]string // the hash of an item's first block: the last such item's key
	begun   bool              // the epoch began in this opening: this index is no old one

	// before, if set, is to be done before what was added goes to the file,
	// which is kept in buf until then (Flusher).
	before func() error
	buf    []byte
	held   int       // lines in buf
	oldest time.Time // when the first of them was added
	closed bool
	anew   int    // times readAnew was called
	said   uint64 // when this device made a statement the index has no more
}

// parseIndex is the index in a file's data; not whole: up to where it is.
func parseIndex(data []byte, path, self string) (x *index, whole bool) {
	x = &index{unread: map[string]bool{}, path: path, self: self, entries: map[string]*entry{}, cursors: map[string]cursor{}, seen: map[string]Seen{}, lacks: map[string]string{}, first: map[string]string{}}
	whole = true
	for r := bufio.NewReader(bytes.NewReader(data)); ; {
		b, err := r.ReadBytes('\n')
		if err == io.EOF && len(b) == 0 {
			break
		}
		var l line
		if err != nil || json.Unmarshal(b, &l) != nil {
			whole = false
			break
		}
		x.lines++
		switch {
		case l.Entry != nil:
			x.entries[l.Entry.Key] = l.Entry
			x.seq = max(x.seq, l.Entry.Seq)
		case l.Drop != "":
			delete(x.entries, l.Drop)
		case l.Lack != nil:
			if x.lacks[l.Lack.Key] = l.Lack.Why; l.Lack.Why == "" {
				delete(x.lacks, l.Lack.Key)
			}
		case l.Cursor != nil:
			x.cursors[l.Peer] = *l.Cursor
		case l.Seen != nil:
			x.seen[l.Peer] = *l.Seen
		case l.Unread != "":
			x.unread[l.Unread] = true
		case l.Read != "":
			delete(x.unread, l.Read)
		case l.Forgot != 0:
			x.forgot = l.Forgot
		case l.Looked:
			x.looked = true
		case l.Shown != 0:
			x.shown = l.Shown
		case l.Epoch != "":
			x.epoch = l.Epoch
			x.writer, x.looked = l.Writer, false
			x.seq = max(x.seq, l.Seq)
			x.forgot = 0
		}
	}
	return x, whole && x.epoch != ""
}

func openIndex(path, self string) (*index, error) {
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	x, whole := parseIndex(data, path, self)
	for k, e := range x.entries {
		x.order = append(x.order, place{e.Seq, k})
		if len(e.Blocks) > 0 {
			x.first[string(e.block(0))] = k
		}
	}
	slices.SortFunc(x.order, func(a, b place) int { return cmp.Compare(a.seq, b.seq) })
	if !whole {
		x.fresh = true
		x.begin()
		// What was lost is to be read from the others again; and what this
		// device said it has, it may have no more, nor pass on.
		clear(x.cursors)
		clear(x.seen)
		clear(x.lacks)
		clear(x.unread) // the first look is to come
		return x, x.rewrite()
	}
	x.f, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	return x, err
}

// begin has the index be another one to the others: they read it from its
// start.
func (x *index) begin() {
	id := rand.Text()[:10]
	x.epoch, x.shown = fmt.Sprintf("%013d-%s", time.Now().UnixMilli(), id), 0
	x.writer, x.looked, x.forgot = x.self+"/"+id, false, 0
	x.begun = true
}

// lose forgets the entries, and what this device said it has: it has lost them. All is
// to be read from the others again.
func (x *index) lose() {
	x.said = max(x.said, x.seen[x.self].At)
	clear(x.entries)
	clear(x.first)
	clear(x.cursors)
	clear(x.seen)
	clear(x.lacks)
	clear(x.unread) // the first look is to come
	x.order = nil
	x.anew++
	x.begin()
	x.failed = cmp.Or(x.failed, errLose) // written anew by the flush
}

var errLose = errors.New("yggsync: the entries are lost")

// goesOn has this device be another writer, in the same index, if there is no
// number left after the one it has in v: a change of its own would be of a
// version nobody takes.
func (x *index) goesOn(v Version) {
	if v[x.writer] >= maxNumber {
		x.writer, x.forgot = x.self+"/"+rand.Text()[:10], 0
		x.failed = cmp.Or(x.failed, errSpent) // written anew by the flush
	}
}

var errSpent = errors.New("yggsync: the writer's numbers are spent")

func (x *index) close() error {
	if x.closed {
		return nil
	}
	err := x.flush()
	x.closed = true
	if x.f != nil {
		err = errors.Join(err, x.f.Close())
		x.f = nil
	}
	return err
}

// rewrite writes the file anew, with nothing out of date in it.
func (x *index) rewrite() error {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	n := 0
	put := func(l line) {
		_ = enc.Encode(l) // strings and numbers: no error
		n++
	}
	put(line{Epoch: x.epoch, Seq: x.seq, Writer: x.writer})
	if x.looked {
		put(line{Looked: true})
	}
	if x.shown != 0 {
		put(line{Shown: x.shown})
	}
	if x.forgot != 0 {
		put(line{Forgot: x.forgot})
	}
	for _, p := range slices.Sorted(maps.Keys(x.cursors)) {
		c := x.cursors[p]
		put(line{Peer: p, Cursor: &c})
	}
	for _, p := range slices.Sorted(maps.Keys(x.seen)) {
		s := x.seen[p]
		put(line{Peer: p, Seen: &s})
	}
	for _, k := range slices.Sorted(maps.Keys(x.lacks)) {
		put(line{Lack: &lack{k, x.lacks[k]}})
	}
	for _, k := range slices.Sorted(maps.Keys(x.unread)) {
		put(line{Unread: k})
	}
	x.order = slices.DeleteFunc(x.order, func(p place) bool { return !x.current(p) })
	for _, p := range x.order {
		put(line{Entry: x.entries[p.key]})
	}
	if x.f != nil { // Windows replaces no file that is open
		x.f.Close()
		x.f = nil
	}
	err := disk.Write(x.path, b.Bytes())
	if err == nil {
		x.f, err = os.OpenFile(x.path, os.O_WRONLY|os.O_APPEND, 0o600)
	}
	x.failed = err
	if err == nil {
		x.lines, x.dirty = n, false
		x.buf, x.held = nil, 0
	}
	return err
}

// add writes a line. Memory has it anyway: what the file did not take, flush
// writes, or tells of.
func (x *index) add(l line) {
	if x.failed != nil {
		return
	}
	b, err := json.Marshal(l)
	switch {
	case err != nil:
	case x.closed:
		return
	case x.before != nil:
		if x.held == 0 {
			x.oldest = time.Now()
		}
		x.buf = append(append(x.buf, b...), '\n')
		x.held++
	default:
		_, err = x.f.Write(append(b, '\n'))
	}
	if err != nil {
		x.failed = err
		return
	}
	x.dirty = true
	x.lines++
}

var errClosed = errors.New("yggsync: the collection is closed")

// due reports whether what is held back is to be flushed by now: much, or
// for long. Killed meanwhile, the device takes it for changes of its own.
func (x *index) due() bool {
	return x.held >= 500 || x.held > 0 && time.Since(x.oldest) > time.Second
}

// flush puts what was added on the disk, and the items it is of before it.
func (x *index) flush() error {
	if x.closed {
		return errClosed
	}
	if x.failed == nil && !x.dirty {
		return nil
	}
	if x.before != nil {
		if err := x.before(); err != nil {
			return err
		}
	}
	if x.failed != nil {
		// Memory has all that is true: a file written anew mends it.
		return x.rewrite()
	}
	if x.lines > 1000+3*(len(x.entries)+len(x.cursors)+len(x.seen)) {
		return x.rewrite()
	}
	if len(x.buf) > 0 {
		if _, err := x.f.Write(x.buf); err != nil {
			return x.rewrite()
		}
		x.buf, x.held = x.buf[:0], 0
	}
	if err := disk.Sync(x.f); err != nil {
		return err
	}
	x.dirty = false
	return nil
}

// set keeps e as its key's entry; told: it is news to the other devices.
func (x *index) set(e entry, told bool) {
	if told {
		x.seq++
		e.Seq = x.seq
		x.order = append(x.order, place{e.Seq, e.Key})
	}
	if was := x.entries[e.Key]; was != nil && len(was.Blocks) > 0 && x.first[string(was.block(0))] == e.Key {
		delete(x.first, string(was.block(0)))
	}
	if len(e.Blocks) > 0 {
		x.first[string(e.block(0))] = e.Key
	}
	x.entries[e.Key] = &e
	x.add(line{Entry: &e})
	x.read(e.Key)
	if !e.Ignored {
		x.lack(e.Key, "")
	}
}

// drop forgets a key, as if it had never been.
func (x *index) drop(key string) {
	x.forget(key)
	x.add(line{Drop: key})
	x.add(line{Forgot: x.forgot})
}

// forget is drop in memory alone. Of the key's versions this writer's part is
// noted: made again on another device, the item comes back with it.
func (x *index) forget(key string) {
	if e := x.entries[key]; e != nil {
		x.forgot = max(x.forgot, e.Version[x.writer])
		delete(x.entries, key)
	}
}

// lack notes that this device does not keep an item ("": it does).
func (x *index) lack(key, why string) {
	if x.lacks[key] == why {
		return
	}
	if x.lacks[key] = why; why == "" {
		delete(x.lacks, key)
	}
	x.add(line{Lack: &lack{key, why}})
}

// notRead notes that the first look into the source could not read an item.
func (x *index) notRead(key string) {
	if !x.unread[key] {
		x.unread[key] = true
		x.add(line{Unread: key})
	}
}

func (x *index) read(key string) {
	if x.unread[key] {
		delete(x.unread, key)
		x.add(line{Read: key})
	}
}

// readAnew has all the others' indexes read from their start.
func (x *index) readAnew() {
	x.anew++
	for p := range x.cursors {
		x.setCursor(p, cursor{})
	}
}

func (x *index) setCursor(peer string, c cursor) {
	if x.cursors[peer] == c {
		return
	}
	x.cursors[peer] = c
	x.add(line{Peer: peer, Cursor: &c})
}

func (x *index) current(p place) bool {
	e := x.entries[p.key]
	return e != nil && e.Seq == p.seq
}

func (x *index) setSeen(device string, s Seen) {
	x.seen[device] = s
	x.add(line{Peer: device, Seen: &s})
}

// had is how much of this index these devices all have.
func (x *index) had(devices ...string) uint64 {
	n := x.seq
	for _, d := range devices {
		p := x.seen[d].Has[x.self]
		if p.Epoch != x.epoch {
			p.After = 0
		}
		n = min(n, p.After)
	}
	return n
}

// top is the seq of the last record there is.
func (x *index) top() uint64 {
	for _, p := range slices.Backward(x.order) {
		if x.current(p) && !x.entries[p.key].Ignored {
			return p.seq
		}
	}
	return 0
}

// since is the records after seq, about size bytes of them at most, and the
// seq they reach.
func (x *index) since(after uint64, size int) (out []Record, last uint64, more bool) {
	last = after
	i := sort.Search(len(x.order), func(i int) bool { return x.order[i].seq > after })
	for _, p := range x.order[i:] {
		if !x.current(p) {
			continue
		}
		e := x.entries[p.key]
		if e.Ignored {
			continue
		}
		size -= 300 + len(e.Key)*6 + len(e.Meta)*6 + len(e.Blocks)*4/3 + 250 + 25*len(e.Version) + 2*len(e.Of[0])
		for w := range e.Version {
			size -= len(w)
		}
		if size < 0 && len(out) > 0 {
			return out, last, true
		}
		out = append(out, e.Record)
		last = p.seq
	}
	return out, last, false
}

// show notes that another device was told of the index up to seq.
func (x *index) show(seq uint64) error {
	if seq > x.shown {
		x.shown = seq
		x.add(line{Shown: seq})
	}
	return x.flush()
}
