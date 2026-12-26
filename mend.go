package yggsync

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/svanichkin/yggsync/internal/disk"
)

// Mend reads the items time and again until ctx ends, slowly: all of them once
// in the time over (0: at once, and one time). One damaged on the disk, whose
// bytes are other ones though nothing says it was changed, is told to
// Config.OnError (ErrDamaged), is given to no device, and is taken from the
// first one met that has it whole. Each call begins at another place: called
// for minutes at a time (on a phone, while it is charged) it comes to all of
// them too.
//
// Only a source whose Stamp is another after any change, and not after
// damage, is mended: a folder is, a Stamp made of the content tells nothing.
func (n *Node) Mend(ctx context.Context, over time.Duration) error {
	type one struct {
		c    *collection
		key  string
		cost int64
	}
	for {
		var all []one
		var total int64
		for _, name := range n.names() {
			c := n.collection(name)
			if c == nil || c.away.Load() {
				continue
			}
			c.mu.Lock()
			for _, e := range c.idx.entries {
				if !e.Deleted && !e.Ignored {
					all = append(all, one{c, e.Key, e.Size + 16<<10}) // to open one is work too
					total += e.Size + 16<<10
				}
			}
			c.unlock()
		}
		slices.SortFunc(all, func(a, b one) int {
			return cmp.Or(cmp.Compare(a.c.name, b.c.name), cmp.Compare(a.key, b.key))
		})
		var done int64
		start, from := time.Now(), 0
		if len(all) > 0 {
			from = rand.IntN(len(all))
		}
		for i := range all {
			if err := ctx.Err(); err != nil {
				return err
			}
			o := all[(from+i)%len(all)]
			n.probe(o.c, o.key)
			done += o.cost
			due := time.Duration(float64(over) * float64(done) / float64(total))
			if err := pause(ctx, due-time.Since(start)); err != nil {
				return err
			}
		}
		if over <= 0 {
			return nil
		}
		if len(all) == 0 {
			if err := pause(ctx, min(over, time.Hour)); err != nil {
				return err
			}
		}
	}
}

func pause(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// probe looks whether an item is whole. While that cannot be told, one known as
// damaged stays so.
func (n *Node) probe(c *collection, key string) {
	ctx, done, err := c.uses.enter(context.Background())
	if err != nil {
		return
	}
	defer done()
	c.mu.Lock()
	e := c.idx.entries[key]
	c.unlock()
	if e == nil || e.Deleted || e.Ignored {
		return
	}
	err = n.sound(ctx, c, e)
	bad := errors.Is(err, ErrDamaged)
	switch {
	case err == nil, bad:
	case errors.Is(err, ErrChanged), errors.Is(err, errClosed): // a Scan's to see
		return
	case errors.Is(err, ErrAway):
		c.away.Store(true)
		return
	default:
		n.failed(c, key, fmt.Errorf("not checked: %w", err))
		return
	}
	c.mu.Lock()
	if now := c.idx.entries[key]; c.closed || now == nil || now.Seq != e.Seq || now.Stamp != e.Stamp || (c.idx.lacks[key] == lackDamaged) == bad {
		c.unlock()
		return // changed meanwhile, or nothing new
	}
	why := ""
	if bad {
		why = lackDamaged
	}
	c.idx.lack(key, why)
	err = c.idx.flush()
	c.unlock()
	if bad {
		n.failed(c, key, errors.Join(ErrDamaged, err))
		n.mu.Lock()
		for s := range n.sessions {
			s.pullSoon()
		}
		n.mu.Unlock()
	}
}

// mend takes the items damaged here from the peer, if it has the same ones.
func (s *Session) mend(ctx context.Context, c *collection) error {
	c.mu.Lock()
	var keys []string
	for k, why := range c.idx.lacks {
		if why == lackDamaged {
			keys = append(keys, k)
		}
	}
	c.unlock()
	var errs []error
	for _, k := range slices.Sorted(slices.Values(keys)) {
		err := s.mendOne(ctx, c, k)
		if e, ok := errors.AsType[*rpcError](err); ok && e.Code == codeGone || errors.Is(err, ErrChanged) {
			continue // it has another one, or none: the next peer
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", k, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Session) mendOne(ctx context.Context, c *collection, key string) (err error) {
	ctx, done, err := c.uses.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer func() {
		if err != nil && c.uses.ended() { // the connection went with it: nothing is wrong
			err = errClosed
		}
	}()
	defer c.lockKey(key)()
	n := s.node
	c.mu.Lock()
	err = n.lookNowLocked(ctx, c, key, nil) // changed by the user since: it is whole
	e := c.idx.entries[key]
	still := c.idx.lacks[key] == lackDamaged
	c.unlock()
	if err != nil || !still || e == nil || e.Deleted {
		return err
	}
	f, err := s.fetch(ctx, c, &e.Record, e)
	if err != nil {
		return err
	}
	defer f.Close()
	c.mu.Lock()
	if now := c.idx.entries[key]; now == nil || now.Seq != e.Seq || now.Stamp != e.Stamp {
		c.unlock()
		return errors.Join(ErrChanged, f.Remove())
	}
	mended := *e
	if mended.Stamp, err = c.write(e.item(), f, e.Stamp); err == nil {
		c.idx.set(mended, false)
		err = c.idx.flush()
	}
	c.unlock()
	if err == nil && n.cfg.OnChange != nil {
		n.cfg.OnChange(c.name, key)
	}
	return err
}

// write puts the bytes in f in the item's place, and gives its new Stamp.
func (c *collection) write(it Item, f Content, old string) (string, error) {
	st, staged := f.(Staged)
	if _, ours := f.(*memPart); ours {
		staged = false
	}
	src, ok := c.src.(Stager)
	var err error
	if staged && ok {
		it, err = src.PutStaged(it, st, old)
	} else {
		it, err = c.src.Put(it, disk.Until(c.uses.ctx, sectionOf(f, it.Size)), old)
	}
	return it.Stamp, err
}

// sound is nil if the item is read and is what it was, ErrDamaged if it is not
// though nothing says it was changed, ErrChanged if it was changed or deleted
// since, and any other error if none of that can be told.
func (n *Node) sound(ctx context.Context, c *collection, e *entry) error {
	same := func() error {
		it, err := c.src.Stat(e.Key)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, ErrIgnored) || errors.Is(err, ErrRefused) || err == nil && it.Stamp != e.Stamp {
			return ErrChanged
		}
		return err
	}
	if err := same(); err != nil {
		return err
	}
	f, err := c.src.Open(e.Key)
	if err == nil {
		defer f.Close()
		var b []byte
		if b, err = hashBlocks(disk.Until(ctx, sectionOf(f, e.Size)), e.Size); err == nil && bytes.Equal(b, e.Blocks) {
			return nil
		}
		// Shorter than it was, or of other bytes. One that cannot be read may be
		// whole.
		if err == nil || errors.Is(err, io.EOF) {
			if err = errors.Join(ErrDamaged, err); unsettled(e.Stamp) {
				err = ErrChanged // in the moment it was read, may be
			}
		}
	}
	if ctx.Err() != nil {
		return c.uses.orClosed(ctx.Err())
	}
	if err := same(); err != nil { // changed as it was read, or gone
		return err
	}
	return err
}
