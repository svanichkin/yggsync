package yggsync

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

const (
	itemsAtOnce  = 32
	blocksAtOnce = 8 // of one item
)

// errAgain: something changed at the peer as it was read, nothing else is
// wrong.
var errAgain = errors.New("yggsync: the peer is changing")

func (s *Session) pull(ctx context.Context, c *collection) error {
	c.mu.Lock()
	at := c.idx.cursors[s.peer]
	before := c.idx.seq
	c.mu.Unlock()
	var failures []error
	var pageErr error
	again := false
	for {
		var p indexPage
		if pageErr = s.rpc.ask(ctx, "index", indexAsk{c.name, at.Epoch, at.After}, &p); pageErr != nil {
			break
		}
		if p.More && p.Epoch == at.Epoch && p.Last <= at.After {
			pageErr = errors.New("yggsync: the peer's index does not go on")
			break
		}
		if pageErr = s.node.learnAll(p.Keys); pageErr != nil {
			break
		}
		fs, gone := s.takeAll(ctx, c, p.Records)
		failures = append(failures, fs...)
		again = again || gone
		at = cursor{p.Epoch, p.Last}
		if len(failures) == 0 && !again { // else it is all read again, up to here
			c.mu.Lock()
			err := s.node.journal.flush()
			if err == nil {
				c.idx.setCursor(s.peer, at)
				err = c.idx.flush()
			}
			c.mu.Unlock()
			if err != nil {
				failures = append(failures, err)
			}
		}
		if p.More && ctx.Err() == nil {
			continue
		}
		if !p.More {
			c.mu.Lock()
			s.node.hearLocked(c, p.Seen)
			var err error
			if len(failures) == 0 && !again { // all of it is here
				err = s.node.sawLocked(c, s.peer, at, p.Seen)
			}
			tell := seenMsg{Collection: c.name, Seen: c.seenLocked()}
			tell.Keys = s.node.keysOf(signers(nil, tell.Seen))
			err = errors.Join(err, c.idx.flush())
			c.mu.Unlock()
			if err != nil {
				failures = append(failures, err)
			} else {
				pageErr = s.rpc.notify("seen", tell)
			}
		}
		break
	}
	c.mu.Lock()
	err := errors.Join(s.node.journal.flush(), c.idx.flush())
	news := c.idx.seq != before
	c.mu.Unlock()
	if news {
		s.node.tell(c)
	}
	if again && len(failures) == 0 && pageErr == nil && err == nil {
		return errAgain
	}
	return errors.Join(append(failures, pageErr, err)...)
}

func (s *Session) takeAll(ctx context.Context, c *collection, rs []Record) (failures []error, again bool) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	slots := make(chan struct{}, itemsAtOnce)
	for i := range rs {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			err := ctx.Err()
			if err == nil {
				err = s.take(ctx, c, &rs[i])
			}
			if err == nil {
				return
			}
			if e, ok := errors.AsType[*rpcError](err); ok && e.Code == codeGone {
				mu.Lock()
				again = true
				mu.Unlock()
				return
			}
			s.node.failed(c, rs[i].Key, err)
			if errors.Is(err, ErrRefused) {
				return
			}
			mu.Lock()
			failures = append(failures, fmt.Errorf("%s: %w", rs[i].Key, err))
			mu.Unlock()
		})
	}
	wg.Wait()
	return failures, again
}

// take deals with a record of the peer's: what is there is looked at first,
// and once more after its bytes have come.
func (s *Session) take(ctx context.Context, c *collection, r *Record) error {
	if err := r.check(s.node, c.name); err != nil {
		return err
	}
	defer c.lockKey(r.Key)()
	n := s.node
	part := filepath.Join(n.cfg.Dir, "tmp", c.dir+"-"+short(r.Key)+"-"+r.id())
	var got *os.File
	defer func() {
		if got != nil {
			got.Close()
		}
	}()
	for range 5 {
		c.mu.Lock()
		if err := n.lookLocked(c, r.Key); err != nil {
			c.mu.Unlock()
			return err
		}
		done, changed, err := n.settleLocked(c, r, got, s.peer)
		l := c.idx.entries[r.Key]
		c.mu.Unlock()
		if changed && n.cfg.OnChange != nil {
			n.cfg.OnChange(c.name, r.Key)
		}
		if errors.Is(err, ErrChanged) {
			continue
		}
		if err != nil {
			return err
		}
		if done {
			if got != nil {
				got.Close()
				got = nil
				_ = os.Remove(part)
			}
			return nil
		}
		if got, err = s.fetch(ctx, c, r, l, part); err != nil {
			return err
		}
	}
	return ErrChanged
}

// settleLocked puts r into the collection. Not done: r's bytes (got) are
// needed first.
func (n *Node) settleLocked(c *collection, r *Record, got *os.File, peer string) (done, changed bool, err error) {
	l := c.idx.entries[r.Key]
	if l == nil {
		l = &entry{Record: Record{Key: r.Key, Deleted: true}} // never was: older than any
	}
	e := entry{Record: *r, from: peer}
	same := l.id() == r.id()
	switch l.Version.compare(r.Version) {
	case newer:
		return true, false, nil
	case equal:
		if same {
			return true, false, nil
		}
	case older:
		if same {
			e.Stamp = l.Stamp
			return true, false, n.setLocked(c, e, nil)
		}
		if !r.Deleted && got == nil {
			return false, false, nil
		}
		err = n.putLocked(c, l, e, got)
		return true, err == nil, err
	}

	// Changed apart.
	e.Version = l.Version.join(r.Version)
	e.By, e.Signer, e.Sig = "", nil, nil // it is for us to sign
	if same {
		// No change of ours: all that join the two come to this version
		// with this content.
		e.Modified = max(l.Modified, r.Modified)
		e.Stamp = l.Stamp
		return true, false, n.setLocked(c, e, nil)
	}
	// The content for this version is chosen here, and may be another where
	// the sides are other ones: so it is a change of ours.
	e.Version = e.Version.bump(n.address, n.now())
	mine := rank(&l.Record, r) > 0
	both := !l.Deleted && !r.Deleted
	if both && c.opts.Merge != nil && n.address > peer {
		// One of the two merges, the other takes what comes of it: each may
		// know another base, and two results would go on being merged for
		// ever. The peer sees the conflict as it pulls from us.
		return true, false, nil
	}
	if got == nil && !r.Deleted && (!mine || both && (c.opts.Merge != nil || c.opts.Conflict == KeepBoth)) {
		return false, false, nil
	}
	if both && c.opts.Merge != nil {
		done, changed, err := n.mergeLocked(c, l, r, e, got, mine)
		if done || err != nil {
			return true, changed, err
		}
	}
	if both && c.opts.Conflict == KeepBoth {
		if err := n.copyLocked(c, l, r, got, mine); err != nil {
			return true, false, err
		}
	}
	if mine {
		e.Record = Record{
			Key: l.Key, Version: e.Version, Deleted: l.Deleted, Size: l.Size,
			Meta: l.Meta, Modified: l.Modified, Blocks: l.Blocks,
		}
		e.Stamp = l.Stamp
		return true, false, n.setLocked(c, e, nil)
	}
	err = n.putLocked(c, l, e, got)
	return true, err == nil, err
}

// putLocked writes e, whose bytes are in f, over l.
func (n *Node) putLocked(c *collection, l *entry, e entry, f Content) error {
	if e.Deleted {
		if !l.Deleted {
			if err := ignore(c.src.Remove(e.Key, l.Stamp), fs.ErrNotExist); err != nil {
				return err
			}
		}
		return n.setLocked(c, e, nil)
	}
	it, err := c.src.Put(Item{Key: e.Key, Size: e.Size, Meta: e.Meta, Modified: e.Modified}, sectionOf(f, e.Size), l.Stamp)
	if err != nil {
		return err
	}
	e.Stamp = it.Stamp
	return n.setLocked(c, e, f)
}

type bytesContent struct{ *bytes.Reader }

func (bytesContent) Close() error { return nil }

func (n *Node) mergeLocked(c *collection, l *entry, r *Record, e entry, got *os.File, mine bool) (done, changed bool, err error) {
	if l.Size > mergeMax || r.Size > mergeMax {
		return false, false, nil
	}
	f, err := c.src.Open(l.Key)
	if err != nil {
		return false, false, errors.Join(err, ErrChanged)
	}
	ours, err := readAll(f, l.Size)
	f.Close()
	if err != nil {
		return false, false, errors.Join(err, ErrChanged)
	}
	if b, err := hashBlocks(bytes.NewReader(ours), l.Size); err != nil || !bytes.Equal(b, l.Blocks) {
		return false, false, ErrChanged
	}
	theirs, err := readAll(got, r.Size)
	if err != nil {
		return false, false, err
	}
	earlier, later, win := ours, theirs, r
	if mine {
		earlier, later, win = theirs, ours, &l.Record
	}
	out, err := c.opts.Merge(l.Key, n.baseOf(c, l, r.Version), earlier, later)
	if err != nil {
		n.failed(c, l.Key, fmt.Errorf("merging: %w", err))
		return false, false, nil
	}
	e.Meta, e.Modified, e.Size = win.Meta, win.Modified, int64(len(out))
	if e.Blocks, err = hashBlocks(bytes.NewReader(out), e.Size); err != nil {
		return false, false, err
	}
	if e.id() == l.id() {
		e.Stamp = l.Stamp
		return true, false, n.setLocked(c, e, nil)
	}
	err = n.putLocked(c, l, e, bytesContent{bytes.NewReader(out)})
	return true, err == nil, err
}

// copyLocked puts the side that lost beside the item, before it is written
// over.
func (n *Node) copyLocked(c *collection, l *entry, r *Record, got *os.File, mine bool) error {
	lost := &l.Record
	if mine {
		lost = r
	}
	key := conflictKey(lost)
	if len(key) > maxKey {
		return ErrRefused
	}
	if err := n.lookLocked(c, key); err != nil {
		return err
	}
	stamp := ""
	if e := c.idx.entries[key]; e != nil {
		if !e.Deleted {
			return nil // another device settled it so already
		}
		stamp = e.Stamp
	}
	var from Content = got
	if !mine {
		f, err := c.src.Open(l.Key)
		if err != nil {
			return errors.Join(err, ErrChanged)
		}
		defer f.Close()
		from = f
	}
	it := Item{Key: key, Size: lost.Size, Meta: lost.Meta, Modified: lost.Modified}
	if _, err := c.src.Put(it, sectionOf(from, lost.Size), stamp); err != nil {
		return err
	}
	return n.lookLocked(c, key)
}

// fetch brings r's bytes into the file part: blocks that are in it since a
// try before, or in the item as it is here (l), are not asked for.
func (s *Session) fetch(ctx context.Context, c *collection, r *Record, l *entry, part string) (*os.File, error) {
	f, err := os.OpenFile(part, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(r.Size); err != nil {
		f.Close()
		return nil, err
	}
	var old Content
	at := map[string]int64{} // the blocks here, by hash
	if l != nil && !l.Deleted && blockSize(l.Size) == blockSize(r.Size) {
		if old, err = c.src.Open(l.Key); err == nil {
			defer old.Close()
			for i := range blockCount(l.Size) {
				at[string(l.block(i))] = i
			}
		}
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	slots := make(chan struct{}, blocksAtOnce)
	for i := range blockCount(r.Size) {
		slots <- struct{}{}
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := s.fetchBlock(ctx, c, r, i, f, old, l, at); err != nil {
				cancel(err)
			}
		})
	}
	wg.Wait()
	if ctx.Err() != nil {
		f.Close() // what has come stays for the next try
		return nil, context.Cause(ctx)
	}
	return f, nil
}

// holds reports whether f has at off the block of that size and hash; it is
// read a piece at a time: a block may be long.
func holds(f io.ReaderAt, off, size int64, hash []byte) bool {
	h := sha256.New()
	_, err := io.CopyN(h, io.NewSectionReader(f, off, size), size)
	return err == nil && bytes.Equal(h.Sum(nil), hash)
}

func (s *Session) fetchBlock(ctx context.Context, c *collection, r *Record, i int64, f *os.File, old Content, l *entry, at map[string]int64) error {
	off, size := r.blockAt(i)
	hash := r.block(i)
	if holds(f, off, size, hash) {
		return nil
	}
	if j, ok := at[string(hash)]; ok {
		from, n := l.blockAt(j)
		if n == size {
			_, err := io.Copy(io.NewOffsetWriter(f, off), io.NewSectionReader(old, from, n))
			if err == nil && holds(f, off, size, hash) {
				return nil
			}
		}
	}
	h := sha256.New()
	for from := int64(0); from < size; from += pieceSize {
		n := min(pieceSize, size-from)
		a, err := s.rpc.call(ctx, "get", getAsk{c.name, r.Key, r.id(), off + from, n})
		if err != nil {
			return err
		}
		if int64(len(a.bytes)) != n {
			return errors.New("yggsync: a piece of another length")
		}
		h.Write(a.bytes)
		if _, err := f.WriteAt(a.bytes, off+from); err != nil {
			return err
		}
	}
	if !bytes.Equal(h.Sum(nil), hash) {
		return errGone // changed there while it was read
	}
	return nil
}
