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
)

// entry is a record as this device keeps it.
type entry struct {
	Record
	Stamp string `json:"stamp,omitempty"`
	Own   bool   `json:"own,omitempty"` // changed here, not taken from another device
	Past  []past `json:"past,omitempty"`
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
	Seq    uint64  `json:"seq,omitempty"`  // with Epoch: those up to it were given out
	Seen   *Seen   `json:"seen,omitempty"` // with Peer: whose it is
	Shown  uint64  `json:"shown,omitempty"`
	Peer   string  `json:"peer,omitempty"`
	Cursor *cursor `json:"cursor,omitempty"`
	Entry  *entry  `json:"entry,omitempty"`
}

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
	seq     uint64
	shown   uint64 // the last seq another device was told of
	entries map[string]*entry
	order   []place // by seq; one whose entry has another seq is out of date
	cursors map[string]cursor
	seen    map[string]Seen // by device, this one too
	fresh   bool            // the epoch began with this opening
}

func openIndex(path, self string) (*index, error) {
	x := &index{path: path, self: self, entries: map[string]*entry{}, cursors: map[string]cursor{}, seen: map[string]Seen{}}
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	whole := true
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
		case l.Cursor != nil:
			x.cursors[l.Peer] = *l.Cursor
		case l.Seen != nil:
			x.seen[l.Peer] = *l.Seen
		case l.Shown != 0:
			x.shown = l.Shown
		case l.Epoch != "":
			x.epoch = l.Epoch
			x.seq = max(x.seq, l.Seq)
		}
	}
	for k, e := range x.entries {
		x.order = append(x.order, place{e.Seq, k})
	}
	slices.SortFunc(x.order, func(a, b place) int { return cmp.Compare(a.seq, b.seq) })
	if !whole || x.epoch == "" {
		x.fresh = true
		x.epoch, x.shown = fmt.Sprintf("%013d-%s", time.Now().UnixMilli(), rand.Text()[:10]), 0
		// What was lost is to be read from the others again; and what this
		// device said it has, it may have no more, nor pass on.
		clear(x.cursors)
		clear(x.seen)
		return x, x.rewrite()
	}
	x.f, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	return x, err
}

func (x *index) close() error {
	err := x.flush()
	if x.f != nil {
		err = errors.Join(err, x.f.Close())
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
	put(line{Epoch: x.epoch, Seq: x.seq})
	if x.shown != 0 {
		put(line{Shown: x.shown})
	}
	for _, p := range slices.Sorted(maps.Keys(x.cursors)) {
		c := x.cursors[p]
		put(line{Peer: p, Cursor: &c})
	}
	for _, p := range slices.Sorted(maps.Keys(x.seen)) {
		s := x.seen[p]
		put(line{Peer: p, Seen: &s})
	}
	x.order = slices.DeleteFunc(x.order, func(p place) bool { return !x.current(p) })
	for _, p := range x.order {
		put(line{Entry: x.entries[p.key]})
	}
	if x.f != nil { // Windows replaces no file that is open
		x.f.Close()
		x.f = nil
	}
	err := writeFile(x.path, b.Bytes())
	if err == nil {
		x.f, err = os.OpenFile(x.path, os.O_WRONLY|os.O_APPEND, 0o600)
	}
	x.failed = err
	if err == nil {
		x.lines, x.dirty = n, false
	}
	return err
}

// syncFile waits for the file to be on the disk (the simulations do without).
var syncFile = (*os.File).Sync

// writeFile replaces the file whole, on the disk when it returns.
func writeFile(path string, data []byte) error {
	tmp := path + ".new"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err := errors.Join(err, syncFile(f), f.Close()); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

// add writes a line. Memory has it anyway: what the file did not take, flush
// writes, or tells of.
func (x *index) add(l line) {
	if x.failed != nil {
		return
	}
	b, err := json.Marshal(l)
	if err == nil {
		_, err = x.f.Write(append(b, '\n'))
	}
	if err != nil {
		x.failed = err
		return
	}
	x.dirty = true
	x.lines++
}

// flush puts what was added on the disk.
func (x *index) flush() error {
	if x.failed != nil {
		// Memory has all that is true: a file written anew mends it.
		return x.rewrite()
	}
	if !x.dirty {
		return nil
	}
	if x.lines > 1000+3*(len(x.entries)+len(x.cursors)+len(x.seen)) {
		return x.rewrite()
	}
	if err := syncFile(x.f); err != nil {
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
	x.entries[e.Key] = &e
	x.add(line{Entry: &e})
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
		if x.current(p) {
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
		size -= 300 + len(e.Key)*6 + len(e.Meta)*6 + len(e.Blocks)*4/3 + 250 + 80*len(e.Version)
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
