package yggsync

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"unicode/utf8"

	"github.com/svanichkin/yggsync/internal/disk"
)

const (
	itemsAtOnce  = 32
	blocksAtOnce = 8 // of one item

	memMax = 1 << 20 // the longest item fetched in memory
)

// errAgain: something changed at the peer as it was read, nothing else is
// wrong.
var errAgain = errors.New("yggsync: the peer is changing")

func (s *Session) pull(ctx context.Context, c *collection) error {
	c.mu.Lock()
	at := c.idx.cursors[s.peer]
	before, anew := c.idx.seq, c.idx.anew
	c.unlock()
	var failures []error
	var pageErr error
	again := false
	for {
		var p indexPage
		if pageErr = s.rpc.ask(ctx, "index", indexAsk{c.name, at.Epoch, at.After}, &p); pageErr != nil {
			if e, ok := errors.AsType[*rpcError](pageErr); ok && e.Code == codeGone {
				pageErr = nil // its source went away since the hello
			}
			break
		}
		if p.More && p.Epoch == at.Epoch && p.Last <= at.After {
			pageErr = errors.New("yggsync: the peer's index does not go on")
			break
		}
		if len(p.Epoch) > maxEpoch {
			pageErr = errors.New("yggsync: the peer's index has no right name")
			break
		}
		if pageErr = s.node.learnAll(s.peer, p.Keys, c.name, p.Records, p.Seen); pageErr != nil {
			break
		}
		fs, gone := s.takeAll(ctx, c, p.Records)
		failures = append(failures, fs...)
		again = again || gone
		at = cursor{p.Epoch, p.Last}
		if len(failures) == 0 && !again { // else it is all read again, up to here
			c.mu.Lock()
			err := s.node.journal.flush()
			if c.idx.anew != anew { // from the start again (readAnew)
				again = true
			} else if err == nil {
				c.idx.setCursor(s.peer, at)
				err = c.idx.flush()
			}
			c.unlock()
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
			if len(failures) == 0 && !again && c.idx.anew == anew { // all of it is here
				err = s.node.sawLocked(c, s.peer, at, p.Seen)
			}
			tell := seenMsg{Collection: c.name, Seen: c.seenLocked()}
			tell.Keys = s.node.keysOf(signers(nil, tell.Seen))
			err = errors.Join(err, c.idx.flush())
			c.unlock()
			if err != nil {
				failures = append(failures, err)
			} else {
				pageErr = s.rpc.notify("seen", tell)
			}
		}
		break
	}
	c.mu.Lock()
	var err error
	if c.closed {
		err = errClosed
	} else {
		err = errors.Join(s.node.journal.flush(), c.idx.flush())
	}
	news := c.idx.seq != before
	c.unlock()
	if news {
		s.node.tell(c)
	}
	if again && len(failures) == 0 && pageErr == nil && err == nil {
		return errAgain
	}
	return errors.Join(append(failures, pageErr, err)...)
}

// takeAll takes a page's records: those deleted last, for what was given
// another name to be found here; then once more those that failed, which may
// have been in the way (a folder where a file is to be).
func (s *Session) takeAll(ctx context.Context, c *collection, rs []Record) (failures []error, again bool) {
	var there, gone []*Record
	for i := range rs {
		if rs[i].Deleted {
			gone = append(gone, &rs[i])
		} else {
			there = append(there, &rs[i])
		}
	}
	if len(gone) == 0 {
		_, failures, again = s.takeSome(ctx, c, there, false)
		return failures, again
	}
	retry, _, again := s.takeSome(ctx, c, there, true)
	_, failures, more := s.takeSome(ctx, c, gone, false)
	_, failed, once := s.takeSome(ctx, c, retry, false)
	return append(failures, failed...), again || more || once
}

func (s *Session) takeSome(ctx context.Context, c *collection, rs []*Record, quiet bool) (failed []*Record, failures []error, again bool) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	slots := make(chan struct{}, itemsAtOnce)
	for _, r := range rs {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			err := ctx.Err()
			if err == nil && c.away.Load() {
				err = ErrAway
			}
			if err == nil {
				err = s.take(ctx, c, r)
			}
			if err == nil {
				err = s.node.flushDue(c)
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
			switch {
			case errors.Is(err, errMalformed):
				key := r.Key
				if len(key) > maxKey || !utf8.ValidString(key) {
					key = ""
				}
				s.node.failed(c, key, err)
				return
			case errors.Is(err, ErrRefused):
				s.node.failed(c, r.Key, err)
				c.lack(r.Key, lackRefused)
				return
			case errors.Is(err, ErrIgnored):
				c.lack(r.Key, lackIgnored)
				return
			case errors.Is(err, ErrAway):
				c.away.Store(true)
			case !errors.Is(err, errClosed) && !quiet:
				s.node.failed(c, r.Key, err)
			}
			mu.Lock()
			failed = append(failed, r)
			failures = append(failures, fmt.Errorf("%s: %w", r.Key, err))
			mu.Unlock()
		})
	}
	wg.Wait()
	return failed, failures, again
}

func (c *collection) lack(key, why string) {
	c.mu.Lock()
	defer c.unlock()
	if key != "" {
		c.idx.lack(key, why)
	}
}

// flushDue writes down what was taken, a batch at a time.
func (n *Node) flushDue(c *collection) error {
	c.mu.Lock()
	defer c.unlock()
	if c.closed || !c.idx.due() {
		return nil
	}
	return errors.Join(n.journal.flush(), c.idx.flush())
}

// take deals with a record of the peer's: what is there is looked at first,
// and once more after its bytes have come.
func (s *Session) take(ctx context.Context, c *collection, r *Record) (err error) {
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
	if err := r.check(s.node, c.name); err != nil {
		return err
	}
	defer c.lockKey(r.Key)()
	n := s.node
	var got Staged
	// While the conflict is being settled the app is told of nothing: what it calls then
	// may wait for the end of that (Settled).
	var settled func()
	unlock := func() {
		if settled != nil {
			c.mu.Unlock()
		} else {
			c.unlock()
		}
	}
	end := func() {
		if settled != nil {
			settled()
			settled = nil
			c.mu.Lock()
			c.unlock()
		}
	}
	defer end()
	var kept string // the side that lost, put beside already (aside.what)
	defer func() {
		switch {
		case got == nil:
		case errors.Is(err, ErrRefused) || errors.Is(err, ErrIgnored): // nobody goes on with it
			_ = got.Remove()
		default:
			got.Close()
		}
	}()
	for tries := 5; tries > 0; tries-- {
		c.mu.Lock()
		var ours uint64 // our last change of it that we know
		l := c.idx.entries[r.Key]
		if l != nil {
			ours = l.Version[c.idx.writer]
		}
		// One deleted we may have forgotten (Trim). And of an index begun in this
		// opening nobody can know more than we do: a number made up is only gone on from.
		if r.Version[c.idx.writer] > max(ours, c.idx.forgot) && (l != nil || !r.Deleted) && !c.idx.begun {
			n.restoredLocked(c)
		}
		err := n.lookLocked(ctx, c, r.Key, false)
		l = c.idx.entries[r.Key]
		if errors.Is(err, errWaits) {
			if o := l.Version.compare(r.Version); o == newer || o == equal {
				unlock()
				return nil // nothing new to settle it with
			}
			err = n.lookNowLocked(ctx, c, r.Key, nil)
			l = c.idx.entries[r.Key]
		}
		if r.Deleted && (l == nil || l.Deleted) && (errors.Is(err, ErrIgnored) || errors.Is(err, ErrRefused)) {
			err = nil // there is nothing here: that it is deleted is to be known
		}
		if err != nil {
			unlock()
			return err
		}
		done, changed, lost, err := n.settleLocked(c, r, got, kept, s.peer)
		l = c.idx.entries[r.Key]
		unlock()
		if done || err != nil && !errors.Is(err, ErrChanged) {
			end()
		}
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
				_ = got.Remove()
				got = nil
			}
			return nil
		}
		if lost != nil { // with no lock: it may be long
			if settled == nil {
				settled = c.settles(r.Key)
			}
			if err := n.putAside(ctx, c, lost, got); errors.Is(err, ErrChanged) {
				continue
			} else if err != nil {
				return err
			}
			if kept == "" { // else it has changed since
				tries++
			}
			kept = lost.what()
			continue
		}
		if src, ok := c.src.(Chooser); ok {
			if err := src.Takes(r.item()); err != nil {
				return err
			}
		}
		f, err := s.fetch(ctx, c, r, l)
		if err != nil {
			return err
		}
		got = f
	}
	return ErrChanged
}

// settleLocked puts r into the collection. Not done: lost is to be put beside first
// (kept: that was), or if it is nil, r's bytes (got) are needed.
func (n *Node) settleLocked(c *collection, r *Record, got Staged, kept, peer string) (done, changed bool, lost *aside, err error) {
	l := c.idx.entries[r.Key]
	if l == nil {
		l = &entry{Record: Record{Key: r.Key, Deleted: true}} // never was: older than any
	}
	e := entry{Record: *r, from: peer}
	same := l.id() == r.id()
	switch l.Version.compare(r.Version) {
	case newer:
		return true, false, nil, nil
	case equal:
		if same {
			return true, false, nil, nil
		}
	case older:
		if same {
			e.Stamp = l.Stamp
			return true, false, nil, n.setLocked(c, e, nil)
		}
		if !r.Deleted && got == nil {
			return false, false, nil, nil
		}
		err = n.putLocked(c, l, e, got)
		return true, err == nil, nil, err
	}

	// Changed apart.
	e.Version = l.Version.join(r.Version)
	e.By, e.Signer, e.Sig = "", nil, nil // it is for us to sign
	if same {
		// No change of ours: all that join the two come to this version
		// with this content.
		e.Modified = max(l.Modified, r.Modified)
		e.Private = l.Private || r.Private
		if e.Of[0] == "" {
			e.Of = l.Of
		}
		e.Stamp = l.Stamp
		return true, false, nil, n.setLocked(c, e, nil)
	}
	if n.address > peer {
		// One of the two settles it, the other takes what comes of it. For a
		// merge each may know another base, and two results would go on being
		// merged for ever; and an answer (Resolver) or a change made on top of
		// one's own settling would be in conflict with the other's. The peer
		// sees the conflict as it pulls from us: ours is told of anew, for the
		// peer may have read it long ago, and have forgotten since what it was
		// (an item deleted, trimmed, and made again).
		c.idx.set(*l, true)
		return true, false, nil, nil
	}
	// The content for this version is chosen here, and may be another where
	// the sides are other ones: so it is a change of ours.
	c.idx.goesOn(e.Version)
	e.Version = e.Version.bump(c.idx.writer, n.now())
	mine := rank(&l.Record, r) > 0
	open := !answered(&l.Record, r)
	both := open && !l.Deleted && !r.Deleted
	merge := open && c.merges(&l.Record, r)
	copyTo := ""
	if both {
		copyTo = c.copyKey(&l.Record, r, mine)
	}
	if got == nil && !r.Deleted && (!mine || merge || copyTo != "") {
		return false, false, nil, nil
	}
	if copyTo != "" {
		lost = &aside{copyTo, l.Record, true, l.Stamp}
		if mine {
			lost = &aside{copyTo, *r, false, ""}
		}
	}
	beside := lost != nil && lost.what() == kept
	if merge && !beside { // else it was tried
		done, changed, err := n.mergeLocked(c, l, r, e, got, mine)
		if done || err != nil {
			return true, changed, nil, err
		}
	}
	if lost != nil && !beside {
		return false, false, lost, nil
	}
	if mine {
		e.Record = Record{
			Key: l.Key, Version: e.Version, Deleted: l.Deleted, Size: l.Size,
			Meta: l.Meta, Modified: l.Modified, Private: l.Private, Blocks: l.Blocks, Of: l.Of,
		}
		e.Stamp = l.Stamp
		return true, false, nil, n.setLocked(c, e, nil)
	}
	err = n.putLocked(c, l, e, got)
	return true, err == nil, nil, err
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
	var err error
	if e.Stamp, err = c.write(e.item(), f, l.Stamp); err != nil {
		return err
	}
	var from Content
	if c.merges(&e.Record) {
		if from, err = c.src.Open(e.Key); err != nil {
			from = nil // a merge with no base, at the worst
		} else {
			defer from.Close()
		}
	}
	return n.setLocked(c, e, from)
}

type bytesContent struct{ *bytes.Reader }

func (bytesContent) Close() error { return nil }

func (n *Node) mergeLocked(c *collection, l *entry, r *Record, e entry, got Staged, mine bool) (done, changed bool, err error) {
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
		if c.sameStamp(l.Key, l.Stamp) {
			return false, false, nil // damaged: it is no side of a merge
		}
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
		if !errors.Is(err, ErrUnmerged) {
			c.failedLocked(l.Key, fmt.Errorf("merging: %w", err))
		}
		return false, false, nil
	}
	e.Of = [2]string{}
	e.Meta, e.Modified, e.Size, e.Private = win.Meta, win.Modified, int64(len(out)), l.Private || r.Private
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

// copyKey is where the side that lost goes, "" if nowhere.
func (c *collection) copyKey(l, r *Record, mine bool) string {
	lost, won := l, r
	if mine {
		lost, won = r, l
	}
	switch {
	case c.opts.Copy != nil:
		return c.opts.Copy(lost.item(), won.item())
	case c.opts.Conflict == KeepBoth:
		return conflictKey(lost)
	}
	return ""
}

// aside is the side of a conflict that lost, to be put at key before it is written
// over. here: it is what this device has at its own key, not what came.
type aside struct {
	key  string
	lost Record
	here bool
	was  string // its stamp
}

func (a *aside) what() string { return a.key + "\x00" + a.lost.id() }

// putAside puts it there, if it is not. ErrChanged: it is another one by now. No lock
// is held. What is to be told of (notes) waits for take's end.
func (n *Node) putAside(ctx context.Context, c *collection, a *aside, got Staged) error {
	it, stamp := a.lost.item(), ""
	for i, k := range []string{a.key, beside(a.key, "-"+a.lost.id()[:8])} {
		if len(k) > maxKey || !utf8.ValidString(k) {
			return ErrRefused
		}
		c.mu.Lock()
		err := n.lookNowLocked(ctx, c, k, nil)
		e := c.idx.entries[k]
		c.mu.Unlock()
		if err != nil {
			return err
		}
		if it.Key = k; e == nil {
			break
		}
		if e.Deleted {
			stamp = e.Stamp
			break
		}
		if e.id() == a.lost.id() || i > 0 {
			return nil // another device settled it so already, or it was so and was changed since
		}
	}
	var from Content = got
	if a.here {
		f, err := c.src.Open(a.lost.Key)
		if err != nil {
			return errors.Join(err, ErrChanged)
		}
		defer f.Close()
		from = f
	}
	put, err := c.src.Put(it, disk.Until(ctx, newWholly(sectionOf(from, a.lost.Size), &a.lost)), stamp)
	damaged := errors.Is(err, ErrChanged) && a.here && c.sameStamp(a.lost.Key, a.was)
	if damaged { // what is left of it
		_, err = c.src.Put(it, disk.Until(ctx, sectionOf(from, a.lost.Size)), stamp)
	}
	if err != nil {
		return err
	}
	var known *hashed
	if it.Size > memMax && put.Size == it.Size && !damaged { // it was read just now
		known = &hashed{stamp: put.Stamp, blocks: a.lost.Blocks}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return n.lookNowLocked(ctx, c, it.Key, known)
}

// sameStamp is whether nothing says that the item was changed since it had the stamp.
func (c *collection) sameStamp(key, stamp string) bool {
	it, err := c.src.Stat(key)
	return err == nil && it.Stamp == stamp && !unsettled(stamp)
}

// wholly reads a record's bytes, and gives ErrChanged where they are other ones: no
// lock keeps the item from being written to as it is read.
type wholly struct {
	r  io.Reader
	of *Record
	h  hash.Hash
	i  int64 // the block it is in
	n  int64 // read of it
}

func newWholly(r io.Reader, of *Record) *wholly { return &wholly{r: r, of: of, h: sha256.New()} }

func (w *wholly) Read(b []byte) (int, error) {
	if w.i == blockCount(w.of.Size) {
		return 0, io.EOF
	}
	_, size := w.of.blockAt(w.i)
	n, err := w.r.Read(b[:min(int64(len(b)), size-w.n)])
	w.h.Write(b[:n])
	if w.n += int64(n); w.n == size {
		if !bytes.Equal(w.h.Sum(nil), w.of.block(w.i)) {
			return 0, ErrChanged
		}
		w.h.Reset()
		w.i, w.n = w.i+1, 0
		return n, nil
	}
	if err == io.EOF { // shorter than it was
		err = ErrChanged
	}
	return n, err
}

// from is where a block is on this device: in which item, at what place.
type from struct {
	key string
	off int64
}

// nearLocked finds the blocks of r that some item here has: the item itself as
// it is now (l), one of the same content (r is a copy of it, or its new
// name), and for a large one, any.
func (c *collection) nearLocked(r *Record, l *entry) map[string]from {
	at := map[string]from{}
	if len(r.Blocks) == 0 {
		return at
	}
	want := map[string]bool{}
	for i := range blockCount(r.Size) {
		want[string(r.block(i))] = true
	}
	of := func(e *entry) {
		if e == nil || e.Deleted {
			return
		}
		for i := range blockCount(e.Size) {
			if want[string(e.block(i))] {
				off, _ := e.blockAt(i)
				at[string(e.block(i))] = from{e.Key, off}
			}
		}
	}
	if r.Size > memMax {
		for _, e := range c.idx.entries {
			of(e)
		}
	} else if k, ok := c.idx.first[string(r.block(0))]; ok {
		of(c.idx.entries[k])
	}
	of(l) // the likeliest: over the others
	return at
}

// likest is the item with the most of the blocks, key itself if it has any.
func likest(at map[string]from, key string) (like string) {
	n := map[string]int{}
	for _, f := range at {
		if f.key == key {
			return key
		}
		if n[f.key]++; n[f.key] > n[like] || n[f.key] == n[like] && f.key < like {
			like = f.key
		}
	}
	return like
}

// stage is where r's bytes are put together: a small item in memory, that no
// secret lies about in a file; a large one in the source's own file, or in
// ours.
func (n *Node) stage(c *collection, r *Record, like string) (f Staged, err error) {
	if r.Size <= memMax {
		return &memPart{b: make([]byte, r.Size)}, nil
	}
	if src, ok := c.src.(Stager); ok {
		f, err = src.Stage(r.item(), r.id(), like)
	} else {
		var file *os.File
		file, err = disk.Open(filepath.Join(n.cfg.Dir, "tmp", c.dir+"-"+short(r.Key)+"-"+r.id()), os.O_RDWR|os.O_CREATE)
		f = filePart{file}
	}
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(r.Size); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

type filePart struct{ *os.File }

func (f filePart) Remove() error {
	f.Close()
	return os.Remove(f.Name())
}

type memPart struct{ b []byte }

func (m *memPart) ReadAt(b []byte, off int64) (int, error) {
	return bytes.NewReader(m.b).ReadAt(b, off)
}

func (m *memPart) WriteAt(b []byte, off int64) (int, error) {
	if off < 0 || off+int64(len(b)) > int64(len(m.b)) {
		return 0, io.ErrShortWrite
	}
	return copy(m.b[off:], b), nil
}

func (m *memPart) Truncate(int64) error { return nil }
func (m *memPart) Close() error         { return nil }
func (m *memPart) Remove() error        { return nil }

// fetch brings r's bytes together: blocks that are in the file since a try
// before, or anywhere in the collection here, are not asked for.
func (s *Session) fetch(ctx context.Context, c *collection, r *Record, l *entry) (Staged, error) {
	c.mu.Lock()
	at := c.nearLocked(r, l)
	c.unlock()
	f, err := s.node.stage(c, r, likest(at, r.Key))
	if err != nil {
		return nil, err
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
			if err := s.fetchBlock(ctx, c, r, i, f, at); err != nil {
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

func (s *Session) fetchBlock(ctx context.Context, c *collection, r *Record, i int64, f Staged, at map[string]from) error {
	off, size := r.blockAt(i)
	hash := r.block(i)
	if holds(f, off, size, hash) {
		return nil
	}
	if p, ok := at[string(hash)]; ok {
		if old, err := c.src.Open(p.key); err == nil {
			_, err := io.Copy(io.NewOffsetWriter(f, off), io.NewSectionReader(old, p.off, size))
			old.Close()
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
