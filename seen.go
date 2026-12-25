package yggsync

import (
	"cmp"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// Seen is what a device says of itself after an exchange: when it was, and
// how much of each device's index it has. Signed by it, it goes from device
// to device: so each knows of all the others whom the history is kept for,
// met or not.
type Seen struct {
	Collection string `json:"collection"`
	Device     string `json:"device"` // its address
	// At is when, Unix milliseconds by its clock, and only goes up: of two,
	// the later counts.
	At uint64 `json:"at"`
	// Has is, by device, how much of its index: taken from it, or through
	// another that had it.
	Has map[string]cursor `json:"has"`
	// Entry and Hash are the last ones of its journal: the others remember
	// them for it, and a journal cut short shows.
	Entry  uint64 `json:"entry"`
	Hash   string `json:"hash"`
	Signer []byte `json:"signer"`
	Sig    []byte `json:"sig"`
	// Without is what of all that it does not keep: a name its system does
	// not allow, a rule. More: that is not the whole list. Full signs them
	// together with the rest; a device of v0.0.2 gives none, and it is not known.
	Without []string `json:"without,omitempty"`
	More    bool     `json:"more,omitempty"`
	Full    []byte   `json:"full,omitempty"`
}

const maxSeen = 256 // statements taken at once, and devices in one

func (s *Seen) message() []byte {
	b := []byte("yggsync seen 1\n")
	str := func(s string) {
		b = binary.BigEndian.AppendUint32(b, uint32(len(s)))
		b = append(b, s...)
	}
	num := func(n uint64) { b = binary.BigEndian.AppendUint64(b, n) }
	str(s.Device)
	str(s.Collection)
	num(s.At)
	num(uint64(len(s.Has)))
	for _, d := range slices.Sorted(maps.Keys(s.Has)) {
		str(d)
		str(s.Has[d].Epoch)
		num(s.Has[d].After)
	}
	num(s.Entry)
	str(s.Hash)
	return b
}

func (s *Seen) fullMessage() []byte {
	b := append([]byte("yggsync seen, without 1\n"), s.message()...)
	for _, k := range s.Without {
		b = append(binary.BigEndian.AppendUint32(b, uint32(len(k))), k...)
	}
	if s.More {
		b = append(b, "more"...)
	}
	return b
}

const maxWithout = 64 << 10 // of keys in a statement, together

// without is the list for a statement of ours.
func (c *collection) without() (keys []string, more bool) {
	size := 0
	for _, k := range slices.Sorted(maps.Keys(c.idx.lacks)) {
		if size += len(k) + 4; size > maxWithout {
			return keys, true
		}
		keys = append(keys, k)
	}
	return keys, false
}

// signed is whether the key in it signed it.
func (s *Seen) signed(collection string) bool {
	return s.Collection == collection && s.fits() && len(s.Signer) == ed25519.PublicKeySize && ed25519.Verify(s.Signer, s.message(), s.Sig)
}

func (s *Seen) check(n *Node, collection string) error {
	if !s.signed(collection) || !n.signs(s.Device, s.Signer) {
		return errors.New("a statement not signed by its device")
	}
	if s.Full == nil || !ed25519.Verify(s.Signer, s.fullMessage(), s.Full) {
		s.Without, s.More, s.Full = nil, false, nil
	}
	return nil
}

const maxEpoch = 64 // bytes, of an epoch's name and of an entry's hash

// fits is whether it is no longer than a statement can be.
func (s *Seen) fits() bool {
	if len(s.Has) > maxSeen || len(s.Hash) > maxEpoch || len(s.Device) > maxEpoch || len(s.Sig) > maxEpoch || len(s.Full) > maxEpoch {
		return false
	}
	size := 0
	for _, k := range s.Without {
		size += len(k) + 4
	}
	for d, p := range s.Has {
		if len(d) > maxEpoch || len(p.Epoch) > maxEpoch {
			return false
		}
	}
	return size <= maxWithout
}

// seenLocked is the statements known, to be passed on: as many as a message has
// room for, each time others if it has not for all.
func (c *collection) seenLocked() (out []Seen) {
	size := 0
	for _, s := range c.idx.seen {
		if !s.fits() { // from a version that took any
			continue
		}
		b, err := json.Marshal(s)
		if err != nil {
			continue
		}
		if size += len(b); size > maxJSON/2 {
			break
		}
		out = append(out, s)
	}
	return out
}

// hearLocked keeps the statements that are news, of our devices.
func (n *Node) hearLocked(c *collection, all []Seen) {
	for _, s := range all[:min(len(all), maxSeen)] {
		d := s.Device
		if d == n.address {
			if s.check(n, c.name) == nil {
				n.remindedLocked(c, &s)
			}
			continue
		}
		if s.At <= c.idx.seen[d].At || !n.ours(d) || s.check(n, c.name) != nil {
			continue
		}
		c.idx.setSeen(d, s)
	}
}

// remindedLocked is of a statement of our own that came back: the journal
// must still have the entry it names. Only one that knows more than we do is
// looked into: the journal is read for it (Share looks into our last own).
func (n *Node) remindedLocked(c *collection, s *Seen) {
	if own := c.idx.seen[n.address]; own.At > 0 && s.At > max(own.At, c.idx.said) {
		c.idx.said = s.At
		n.restoredLocked(c)
	}
	if own := c.idx.seen[n.address]; s.At <= own.At && s.Entry <= own.Entry || s.Entry == 0 || c.reminded {
		return
	}
	if err := n.journal.has(s.Entry, s.Hash); err != nil {
		c.reminded = true // told once: our next statement takes its place
		c.failedLocked("", err)
	}
}

// restoredLocked is of an index that is an old one, from a backup, as the
// others show: they have read past its end, and would not see what comes there
// now; and what is changed here is not on top of what was changed since.
func (n *Node) restoredLocked(c *collection) {
	c.idx.begin()
	c.idx.looked = true                              // its entries are known, if old
	c.idx.failed = cmp.Or(c.idx.failed, errRestored) // written anew by the flush
	n.tell(c)
}

var errRestored = errors.New("yggsync: the index is an old one")

const sayAgain = uint64(time.Minute / time.Millisecond) // with nothing new but the time

// sawLocked is after all of peer's index up to at was taken: what peer had
// of the others' (theirs) is here by that too.
func (n *Node) sawLocked(c *collection, peer string, at cursor, theirs []Seen) error {
	own := c.idx.seen[n.address]
	has := maps.Clone(own.Has)
	if has == nil {
		has = map[string]cursor{}
	}
	// An index of a time to come is made up, or its device's clock is far ahead:
	// it would be over any true one for good. Only from the device itself is it taken.
	last := fmt.Sprintf("%013d", n.now().Add(24*time.Hour).UnixMilli())
	maps.DeleteFunc(has, func(d string, p cursor) bool { return p.Epoch > last && p.Epoch != c.idx.cursors[d].Epoch })
	for _, s := range theirs {
		if s.Device != peer || s.check(n, c.name) != nil {
			continue
		}
		if len(s.Without) > 0 {
			continue // something did not come through it, and may be here still
		}
		for d, p := range s.Has {
			// Epochs sort by when they began.
			if was := has[d]; d != n.address && n.ours(d) && p.Epoch <= last &&
				cmp.Or(cmp.Compare(p.Epoch, was.Epoch), cmp.Compare(p.After, was.After)) > 0 {
				has[d] = p
			}
		}
	}
	has[peer] = at
	now := uint64(max(n.now().UnixMilli(), 0))
	without, more := c.without()
	if maps.Equal(has, own.Has) && slices.Equal(without, own.Without) && more == own.More && own.Full != nil && now < own.At+sayAgain {
		return nil
	}
	s := Seen{Collection: c.name, Device: n.address, At: max(own.At+1, c.idx.said+1, now), Has: has, Signer: n.public(), Without: without, More: more}
	var err error
	if s.Entry, s.Hash, err = n.journal.end(); err != nil {
		return err
	}
	s.Sig, s.Full = ed25519.Sign(n.key, s.message()), ed25519.Sign(n.key, s.fullMessage())
	c.idx.setSeen(n.address, s)
	return nil
}

// Status is where one of the other devices is with a collection.
type Status struct {
	Device string
	// Last is when it last took all another device had, by its own clock;
	// zero: not known to have ever.
	Last time.Time
	// Behind: it has not got yet all that is here. The history it lacks is
	// kept for it (Trim).
	Behind bool
}

// Status is of all the other devices, the one longest away first:
// what is kept, is kept for it.
func (n *Node) Status(name string) []Status {
	c := n.collection(name)
	if c == nil {
		return nil
	}
	var out []Status
	devices := n.Devices()
	c.mu.Lock()
	for _, d := range devices {
		st := Status{Device: d, Behind: c.idx.had(d) < c.idx.top()}
		if s, ok := c.idx.seen[d]; ok {
			st.Last = time.UnixMilli(int64(s.At))
		}
		out = append(out, st)
	}
	c.unlock()
	slices.SortFunc(out, func(a, b Status) int {
		return cmp.Or(a.Last.Compare(b.Last), cmp.Compare(a.Device, b.Device))
	})
	return out
}

// Copies are the other devices known to have the item as it is here: they
// have it on their disk, and said so. One that is not in it may have it too: it
// was not met since, or is of v0.0.2, that does not say what it could not keep.
func (n *Node) Copies(name, key string) []string {
	c := n.collection(name)
	if c == nil {
		return nil
	}
	devices := n.Devices()
	c.mu.Lock()
	defer c.unlock()
	e := c.idx.entries[key]
	if e == nil || e.Deleted || e.Ignored {
		return nil
	}
	var out []string
	for _, d := range devices {
		if s := c.idx.seen[d]; s.Full != nil && !s.More && !slices.Contains(s.Without, key) && c.idx.had(d) >= e.Seq {
			out = append(out, d)
		}
	}
	return out
}

// end is the journal's last entry, on the disk.
func (j *journal) end() (n uint64, hash string, err error) {
	err = j.flush()
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.n, j.last, err
}

// has is nil when the journal has that entry, or has trimmed it since.
func (j *journal) has(n uint64, hash string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	first := j.n + 1 - uint64(len(j.hashes))
	switch {
	case n > j.n:
		return fmt.Errorf("the journal was cut short: other devices remember entry %d", n)
	case n >= first && hex.EncodeToString(j.hashes[n-first][:]) != hash:
		return fmt.Errorf("the journal was written anew: entry %d is not the one other devices remember", n)
	}
	return nil
}
