package yggsync

import (
	"context"
	"errors"
	"io"
	"strings"
)

// Item is one thing a source holds: a file, a token, a card.
//
// Key and Meta are UTF-8: one that is not is ErrRefused.
type Item struct {
	Key  string
	Size int64
	// Meta is what is kept of the item besides its bytes, in the source's
	// own words ("dir", "executable"). A change of it is a change of the
	// item. Only what means the same on every device belongs here. A source
	// that cannot keep it gives SameMeta.
	Meta string
	// Modified is when it was changed, Unix milliseconds: of two devices'
	// changes made apart, the later one wins. 0: the source does not know;
	// it is when the core came upon the change.
	Modified int64
	// Private: on this device it is closed to the other users of the computer. The
	// others are told, so that it is so from the start where it is put. It is no
	// change of the item.
	Private bool
	// ID names the content, Meta too: the same on every device. Of, if set, are the IDs of
	// the two this one is the answer to (Node.Answered). The core sets them; what a source
	// gives in them is not looked at.
	ID string
	Of [2]string
	// Stamp is another one whenever the item may have changed (for a file:
	// its time, size and inode). It stays on this device, is UTF-8 and never "".
	Stamp string
}

// Unsettled is the end of a Stamp of an item changed just now, that may change once
// more with no other time to tell it by (the times of files go by steps). The item is
// read again at each look, though its Stamp is the same, until the source gives one
// without it; and other bytes than were read are a change, not damage (Mend, Verify).
const Unsettled = "~"

func unsettled(stamp string) bool { return strings.HasSuffix(stamp, Unsettled) }

// SameMeta is the Meta of an item whose source cannot tell it: it is as it
// was. With a Meta after it, SameMeta+"x", it is that if it was, or else "": a
// system with no "executable" tells a file from a folder still.
const SameMeta = "?"

// Content is an item's bytes, open for reading.
type Content interface {
	io.ReaderAt
	io.Closer
}

// Source is where a collection's items are kept on this device. The core
// calls it from several goroutines, though never two changes of one key at
// once.
type Source interface {
	// List is all there is. When it cannot be told, it must be an error: an
	// item not listed is one deleted. ErrAway when the whole of it is not
	// there now (its disk is not connected). ErrLost when it is there, and has lost
	// what it had: List is called once more then, for what there is.
	List(ctx context.Context) ([]Item, error)
	// Stat is one item; fs.ErrNotExist when there is none, ErrIgnored or
	// ErrRefused when it is not to be, or cannot be, synced here.
	Stat(key string) (Item, error)
	// Open is the item's bytes; fs.ErrNotExist when there is none.
	Open(key string) (Content, error)
	// Put writes the item (its Stamp is not set) whole or not at all, over
	// the one with stamp old ("": there is none), and gives it as it is now.
	// ErrChanged when another one is there; ErrRefused when this device can
	// never hold it.
	//
	// What Put and Remove did is on the disk when they return, and is there
	// after the power is gone: only then are the other devices told that it
	// is here. A source for which that is slow is a Flusher.
	Put(it Item, content io.Reader, old string) (Item, error)
	// Remove deletes the item with stamp old; ErrChanged when it is another.
	Remove(key, old string) error
}

// Flusher is a Source whose Put and Remove need not wait for the disk: Flush
// does, for all they have done before it. The core calls it before it writes
// down, or tells anyone, that the items are here.
type Flusher interface {
	Source
	Flush() error
}

// Stager is a Source that takes an item's bytes in a file of its own, for
// large ones: they are written once, and those that are here already not at
// all.
type Stager interface {
	Source
	// Stage opens the file it.Size bytes are to be put together in. id names
	// them: the file of a try before, of the same key and id, is to be found
	// again. It may have anything in it, best what the item like has, the one
	// here with the most of its blocks ("" for none): the core checks each
	// block and writes those that are other ones. The source clears away
	// those left for long.
	Stage(it Item, id, like string) (Staged, error)
	// PutStaged is Put with the bytes in s, which is closed by it and becomes
	// the item. On an error s stays as it was.
	PutStaged(it Item, s Staged, old string) (Item, error)
}

// Chooser is a Source that says by an item's Size and Meta whether it can take
// it, before its bytes are asked for: nil, ErrRefused or ErrIgnored.
type Chooser interface {
	Source
	Takes(it Item) error
}

// Staged is a file an item is put together in.
type Staged interface {
	io.ReaderAt
	io.WriterAt
	Truncate(size int64) error
	Close() error
	// Remove closes it and throws it away; after PutStaged it does nothing.
	Remove() error
}

var (
	// ErrChanged: the item is not the one the core knew. It looks again.
	ErrChanged = errors.New("yggsync: the item has changed meanwhile")
	// ErrRefused: the item can never be kept here (a name the system does
	// not allow). It is told to Config.OnError and passed over.
	ErrRefused = errors.New("yggsync: the item cannot be kept on this device")
	// ErrIgnored: the item is not synced here, by a rule of the source's. It is
	// not one deleted: it stays as it is, here and on the others. When the
	// rule is gone, the next Scan goes on with it.
	ErrIgnored = errors.New("yggsync: the item is not synced on this device")
	// ErrAway: the source is not there now, its disk is not connected. The
	// collection waits (Node.Waiting) until a Scan finds it again.
	ErrAway = errors.New("yggsync: the source is not there now")
	// ErrLost, of List: what the source had was lost, not deleted. What was known of
	// it here is forgotten, as by Options.Anew, and it comes back from the others.
	ErrLost = errors.New("yggsync: the source has lost what it had")
)
