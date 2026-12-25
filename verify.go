package yggsync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
)

// ErrDamaged: an item's bytes are not those it was signed with, though
// nothing says it was changed.
var ErrDamaged = errors.New("yggsync: the item is damaged")

// Verify reads all that is kept here and checks it: each item against its
// hashes, each record's signature, and the journal. It mends nothing. What
// was changed and not scanned yet is passed over. nil: all is as it should
// be; else the errors joined, errors.Is(err, ErrDamaged) of an item.
func (n *Node) Verify(ctx context.Context) error {
	var errs []error
	for _, err := range n.History() {
		if err != nil {
			errs = append(errs, fmt.Errorf("the journal: %w", err))
		}
	}
	for _, name := range n.names() {
		c := n.collection(name)
		if c == nil {
			continue
		}
		c.mu.Lock()
		var all []*entry
		for _, e := range c.idx.entries {
			all = append(all, e)
		}
		c.mu.Unlock()
		slices.SortFunc(all, func(a, b *entry) int { return bytes.Compare([]byte(a.Key), []byte(b.Key)) })
		for _, e := range all {
			if ctx.Err() != nil {
				return errors.Join(append(errs, ctx.Err())...)
			}
			if err := n.verify(c, e); err != nil {
				errs = append(errs, fmt.Errorf("%s: %s: %w", name, e.Key, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (n *Node) verify(c *collection, e *entry) error {
	if err := e.check(n, c.name); err != nil {
		return err
	}
	if e.Deleted {
		return nil
	}
	same := func() bool {
		it, err := c.src.Stat(e.Key)
		return err == nil && it.Stamp == e.Stamp
	}
	if !same() {
		return nil
	}
	f, err := c.src.Open(e.Key)
	if err == nil {
		defer f.Close()
		var b []byte
		if b, err = hashBlocks(sectionOf(f, e.Size), e.Size); err == nil && bytes.Equal(b, e.Blocks) {
			return nil
		}
	}
	if !same() { // changed as it was read
		return nil
	}
	return errors.Join(ErrDamaged, err)
}
