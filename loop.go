package yggsync

import (
	"context"
	"errors"
	"slices"
	"time"
)

// ErrLoop: an item is changed here each time it comes from another device, and
// there each time it comes back, so that it would go round for ever: a source
// that does not give what was put into it, another sync program, an app that
// rewrites what it reads. The change waits, twice as long each time, an hour at
// the most. One made here meanwhile is sent at once.
var ErrLoop = errors.New("yggsync: the item is changed back and forth by itself")

const (
	loopSoon  = 2 * time.Minute // a change this soon after the taking may be of itself: a scan is each minute
	loopSame  = 8               // so many in turn, each to a content given before
	loopAny   = 100             // or to any: a game may go so too, so the wait is short
	loopKnown = 8               // contents remembered
)

var loopUnit = time.Second // the first wait

// turns are of an item that is changed here soon after it was taken from
// another device, time and again.
type turns struct {
	n, same int
	gave    []string // the ids of the last contents it was changed to

	seq   uint64      // of the entry the change was found over
	id    string      // of the content that waits
	stamp string      // and its stamp
	wait  *time.Timer // nil: it does not
}

// waitsLocked reports whether the change to stamp, over e, is one that is to
// wait still. Another change is the user's.
func (c *collection) waitsLocked(e *entry, stamp string) bool {
	t := c.turns[e.Key]
	if t == nil || t.wait == nil || t.seq != e.Seq {
		return false
	}
	return t.stamp == stamp // else what it is, loopsLocked sees
}

// loopsLocked counts a change to stamp, of content id, found over e, and
// reports whether it is to wait.
func (n *Node) loopsLocked(c *collection, e *entry, id, stamp string) bool {
	t := c.turns[e.Key]
	if t != nil && t.seq == e.Seq {
		if t.wait != nil && t.id == id { // the same one, by another stamp
			t.stamp = stamp
			return true
		}
		if t.wait != nil { // another one: the user's
			c.stillLocked(e.Key)
		}
		return false // it has waited
	}
	if e.Own || e.Marked == 0 || n.now().Sub(time.UnixMilli(e.Marked)) > loopSoon {
		c.stillLocked(e.Key)
		return false
	}
	if t == nil {
		t = &turns{}
		c.turns[e.Key] = t
	}
	t.stop()
	t.seq, t.id, t.stamp = e.Seq, id, stamp
	if t.n++; slices.Contains(t.gave, id) {
		t.same++
	} else {
		t.same = 0
		t.gave = append(t.gave[max(0, len(t.gave)-loopKnown+1):], id)
	}
	var d time.Duration
	switch {
	case t.same >= loopSame:
		d = min(loopUnit<<min(t.same-loopSame, 20), 3600*loopUnit)
	case t.n >= loopAny:
		d = min(loopUnit<<min(t.n-loopAny, 20), 60*loopUnit)
	default:
		return false
	}
	t.wait = time.AfterFunc(d, func() {
		c.mu.Lock()
		mine := c.turns[e.Key] == t && t.seq == e.Seq
		if mine {
			t.wait = nil
		}
		c.unlock()
		if mine {
			_ = n.Changed(context.Background(), c.name, e.Key) // told to OnError
		}
	})
	c.failedLocked(e.Key, ErrLoop)
	return true
}

func (t *turns) stop() {
	if t.wait != nil {
		t.wait.Stop()
		t.wait = nil
	}
}

// goLocked ends the waiting of a change: another device's came.
func (c *collection) goLocked(key string) {
	if t := c.turns[key]; t != nil {
		t.stop()
	}
}

// stillLocked forgets the turns of an item.
func (c *collection) stillLocked(key string) {
	c.goLocked(key)
	delete(c.turns, key)
}

// endLocked is of a collection that is no more used.
func (c *collection) endLocked() {
	c.closed = true
	for _, t := range c.turns {
		t.stop()
	}
	clear(c.turns)
}
