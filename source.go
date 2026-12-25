package yggsync

import (
	"context"
	"errors"
	"io"
)

// Item is one thing a source holds: a file, a token, a card.
type Item struct {
	Key  string
	Size int64
	// Meta is what is kept of the item besides its bytes, in the source's
	// own words ("dir", "executable"). A change of it is a change of the
	// item. Only what means the same on every device belongs here.
	Meta string
	// Modified is when it was changed, Unix milliseconds: of two devices'
	// changes made apart, the later one wins.
	Modified int64
	// Stamp is another one whenever the item may have changed (for a file:
	// its time, size and inode). It stays on this device and is never "".
	Stamp string
}

// Content is an item's bytes, open for reading.
type Content interface {
	io.ReaderAt
	io.Closer
}

// Source is where a collection's items are kept on this device. The core
// calls it from several goroutines, though never two changes of one key at
// once.
type Source interface {
	// List is all there is. When it cannot be told (the folder's disk is not
	// there), it must be an error: an item not listed is one deleted.
	List(ctx context.Context) ([]Item, error)
	// Stat is one item; fs.ErrNotExist when there is none.
	Stat(key string) (Item, error)
	// Open is the item's bytes; fs.ErrNotExist when there is none.
	Open(key string) (Content, error)
	// Put writes the item (its Stamp is not set) whole or not at all, over
	// the one with stamp old ("": there is none), and gives it as it is now.
	// ErrChanged when another one is there; ErrRefused when this device can
	// never hold it.
	Put(it Item, content io.Reader, old string) (Item, error)
	// Remove deletes the item with stamp old; ErrChanged when it is another.
	Remove(key, old string) error
}

var (
	// ErrChanged: the item is not the one the core knew. It looks again.
	ErrChanged = errors.New("yggsync: the item has changed meanwhile")
	// ErrRefused: the item can never be kept here (a name the system does
	// not allow). It is told to Config.OnError and passed over.
	ErrRefused = errors.New("yggsync: the item cannot be kept on this device")
)
