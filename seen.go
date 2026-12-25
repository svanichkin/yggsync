package yggsync

import (
	"cmp"
	"crypto/ed25519"
	"encoding/binary"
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

func (s *Seen) check(n *Node, collection string) error {
	if s.Collection != collection || len(s.Has) > maxSeen || len(s.Signer) != ed25519.PublicKeySize ||
		!ed25519.Verify(s.Signer, s.message(), s.Sig) || !n.signs(s.Device, s.Signer) {
		return errors.New("a statement not signed by its device")
	}
	return nil
}

// seenLocked is all the statements known, to be passed on.
func (c *collection) seenLocked() []Seen {
	return slices.Collect(maps.Values(c.idx.seen))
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
	if own := c.idx.seen[n.address]; s.At <= own.At && s.Entry <= own.Entry || s.Entry == 0 || c.reminded {
		return
	}
	if err := n.journal.has(s.Entry, s.Hash); err != nil {
		c.reminded = true // told once: our next statement takes its place
		n.failed(c, "", err)
	}
}

const sayAgain = uint64(time.Minute / time.Millisecond) // with nothing new but the time

// sawLocked is after all of peer's index up to at was taken: what peer had
// of the others' (theirs) is here by that too.
func (n *Node) sawLocked(c *collection, peer string, at cursor, theirs []Seen) error {
	own := c.idx.seen[n.address]
	has := maps.Clone(own.Has)
	if has == nil {
		has = map[string]cursor{}
	}
	for _, s := range theirs {
		if s.Device != peer || s.check(n, c.name) != nil {
			continue
		}
		for d, p := range s.Has {
			// Epochs sort by when they began.
			if was := has[d]; d != n.address && n.ours(d) &&
				cmp.Or(cmp.Compare(p.Epoch, was.Epoch), cmp.Compare(p.After, was.After)) > 0 {
				has[d] = p
			}
		}
	}
	has[peer] = at
	now := uint64(max(n.now().UnixMilli(), 0))
	if maps.Equal(has, own.Has) && now < own.At+sayAgain {
		return nil
	}
	s := Seen{Collection: c.name, Device: n.address, At: max(own.At+1, now), Has: has, Signer: n.public()}
	var err error
	if s.Entry, s.Hash, err = n.journal.end(); err != nil {
		return err
	}
	s.Sig = ed25519.Sign(n.key, s.message())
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
	c.mu.Unlock()
	slices.SortFunc(out, func(a, b Status) int {
		return cmp.Or(a.Last.Compare(b.Last), cmp.Compare(a.Device, b.Device))
	})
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
	for e, err := range j.events() {
		switch {
		case err != nil:
			return err
		case e.N > n:
			return nil
		case e.N == n && e.hash == hash:
			return nil
		case e.N == n:
			return fmt.Errorf("the journal was written anew: entry %d is not the one other devices remember", n)
		}
	}
	return fmt.Errorf("the journal was cut short: other devices remember entry %d", n)
}
