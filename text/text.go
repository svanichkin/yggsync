// Package text has documents of plain text be edited on several devices, by
// several people, at once: on touch each sees the others' edits within a
// second, and edits made with no connection come together when they meet. There
// are no conflicts, and nothing to be settled.
//
//	notes, err := text.Share(n, "notes", store, text.Options{OnNews: func(name string) { … }})
//	d, err := notes.Open("shopping")
//	show(d.String())
//	…
//	d.Edit(5, 0, "milk\n") // the user typed it, at character 5
//	…
//	for _, e := range d.Take() { // told by OnNews: others' edits
//		change(e.Pos, e.Del, e.Ins)
//	}
//
// The documents are in the app's own store (kv.KV): a table of its database, a
// folder. What is in it is this package's, not the text as such: it is to be
// changed by a Doc alone.
//
// Of a file any editor writes whole, package folder merges the lines; this
// one is for an app that has the editor.
package text

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/diff"
	"github.com/svanichkin/yggsync/kv"
)

const (
	maxValue = 16 << 10 // about; the next goes to a new one: a value is sent whole
	maxOnce  = 4 << 10  // characters of one insertion in a value
	manyOps  = 1000     // others' edits at once, past which they are told of by comparing
	again    = 5 * time.Second
)

// Options are a Text's.
type Options struct {
	// OnNews tells that others' edits of an open document have come: Take puts
	// them in it. It is called in a goroutine of its own.
	OnNews func(name string)
	// OnError tells of a document that could not be written to the store; it is
	// tried again.
	OnError func(name string, err error)
	// Every is how often edits are written and sent as the user types (0: half
	// a second). Each time is an entry in the journal of every device.
	Every time.Duration
}

// Text is the documents shared.
type Text struct {
	opts  Options
	store kv.KV // as kv has it
	own   kv.KV // the same, for the documents (noting)
	kv    *kv.Store
	self  string     // this device, in the keys
	lock  sync.Mutex // held while the store is changed
	early []string   // changed before kv was there

	mu     sync.Mutex
	docs   map[string]*Doc
	wake   chan struct{}
	stop   context.CancelFunc
	ended  chan struct{}
	closed bool
	uses   sync.WaitGroup // of enter

	closing sync.Mutex // Close, one at a time
	left    bool       // kv is closed
	saved   bool       // all is in the store, and on the disk
}

// Share keeps the documents in store the same on all the devices that share
// them under that name. The store is for them alone.
func Share(n *yggsync.Node, name string, store kv.KV, opts Options) (*Text, error) {
	if opts.Every == 0 {
		opts.Every = time.Second / 2
	}
	h := sha256.Sum256([]byte(n.Address()))
	ctx, stop := context.WithCancel(context.Background())
	t := &Text{
		opts: opts, store: store, self: hex.EncodeToString(h[:5]), docs: map[string]*Doc{},
		wake: make(chan struct{}, 1), stop: stop, ended: make(chan struct{}),
	}
	t.own = noting{store, t}
	o := kv.Options{Lock: &t.lock, Merge: func(_ string, _, a, b []byte) ([]byte, error) {
		out, err := join(a, b)
		if err != nil {
			return nil, yggsync.ErrUnmerged
		}
		return out, nil
	}}
	shared, err := kv.Share(n, name, t.watched(), o)
	if err != nil {
		stop()
		return nil, err
	}
	t.lock.Lock()
	t.kv = shared
	t.kv.Changed(t.early...)
	t.lock.Unlock()
	go t.write(ctx)
	return t, nil
}

// watched is the store, with what other devices put in it seen by the
// documents open.
func (t *Text) watched() kv.KV {
	w := watched{t.store, t}
	if f, ok := t.store.(flusher); ok {
		return watchedFlusher{w, f}
	}
	return w
}

type flusher interface{ Flush() error }

// noting is the store, for what does not go through kv: kv is to know that it was away.
type noting struct {
	kv.KV
	t *Text
}

func (s noting) note(err error) error {
	if errors.Is(err, yggsync.ErrAway) {
		s.t.kv.Away()
	}
	return err
}

func (s noting) Get(key string) ([]byte, bool, error) {
	v, ok, err := s.KV.Get(key)
	return v, ok, s.note(err)
}

func (s noting) Set(key string, value []byte) error { return s.note(s.KV.Set(key, value)) }

func (s noting) Keys() ([]string, error) {
	keys, err := s.KV.Keys()
	return keys, s.note(err)
}

type watched struct {
	kv.KV
	t *Text
}

type watchedFlusher struct {
	watched
	flusher
}

// Set never loses what there is: a value from a device whose store was put
// back from a backup may lack what it wrote itself since, and we have; and one that was
// damaged there is not one at all.
func (w watched) Set(key string, value []byte) error {
	name, _, ok := cutKey(key)
	if !ok {
		return w.KV.Set(key, value)
	}
	was, ok, err := w.KV.Get(key)
	if err != nil {
		return err
	}
	all := value
	if ok {
		if both, err := join(value, was); err == nil {
			if same, err := join(value, value); err != nil || !bytes.Equal(both, same) { // err: it was damaged there
				all = both
			}
		}
	}
	if err := w.KV.Set(key, all); err != nil {
		return err
	}
	if !bytes.Equal(all, value) {
		// The others are to have it too.
		if w.t.kv == nil {
			w.t.early = append(w.t.early, key)
		} else {
			w.t.kv.Changed(key)
		}
	}
	w.t.mu.Lock()
	d := w.t.docs[name]
	w.t.mu.Unlock()
	if d != nil {
		d.mu.Lock()
		d.news = append(d.news, all)
		d.mu.Unlock()
		if w.t.opts.OnNews != nil {
			go w.t.opts.OnNews(name) // it may open and write documents: not under the lock
		}
	}
	return nil
}

// The keys of a document are "name/device-number".
func cutKey(key string) (name, device string, ok bool) {
	i := strings.LastIndexByte(key, '/')
	if i <= 0 {
		return "", "", false
	}
	return key[:i], key[i+1:], true
}

func (t *Text) key(name string, i int) string { return fmt.Sprint(name, "/", t.self, "-", i) }

// Docs are the names of the documents there are, those deleted left out; one
// nothing was ever written in is not there.
func (t *Text) Docs() ([]string, error) {
	done, err := t.enter()
	if err != nil {
		return nil, err
	}
	defer done()
	keys, err := t.own.Keys()
	if err != nil {
		return nil, err
	}
	all := map[string]bool{} // whether it may be deleted
	for _, k := range keys {
		name, _, ok := cutKey(k)
		if !ok {
			continue
		}
		b, ok, err := t.own.Get(k)
		if err != nil {
			return nil, err
		}
		if ok {
			all[name] = all[name] || saysGone(b)
		}
	}
	for name, gone := range all {
		if !gone {
			continue
		}
		d, err := t.load(name)
		if err == nil && d.seq.size == 0 {
			delete(all, name)
			err = d.erase()
		}
		if err != nil {
			return nil, err
		}
	}
	return slices.Sorted(maps.Keys(all)), nil
}

var errClosed = errors.New("text: closed")

// enter begins something the app asked for, that Close is to wait for.
func (t *Text) enter() (done func(), err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, errClosed
	}
	t.uses.Add(1)
	return t.uses.Done, nil
}

// Open gives a document, a new and empty one if there is none of that name.
// Opened again before its Close it is the same one; as it is being closed, that is
// waited for.
func (t *Text) Open(name string) (*Doc, error) {
	done, err := t.enter()
	if err != nil {
		return nil, err
	}
	defer done()
	return t.open(name, true)
}

// open is Open; asked: by the app, that has the document from now on.
func (t *Text) open(name string, asked bool) (d *Doc, err error) {
	if name == "" || !utf8.ValidString(name) {
		return nil, errors.New("text: a name is to be some UTF-8")
	}
	for {
		var fresh bool
		if d, fresh, err = t.find(name); err != nil {
			return nil, err
		}
		d.mu.Lock()
		closing := d.ending
		d.asked = d.asked || asked && closing == nil
		d.mu.Unlock()
		if closing != nil {
			<-closing
			continue
		}
		if fresh {
			err = d.erase()
		}
		return d, err
	}
}

func (t *Text) find(name string) (d *Doc, fresh bool, err error) {
	t.lock.Lock() // nothing comes between the reading and docs
	defer t.lock.Unlock()
	t.mu.Lock()
	d = t.docs[name]
	t.mu.Unlock()
	if d != nil {
		return d, false, nil
	}
	if d, err = t.load(name); err != nil {
		return nil, false, err
	}
	t.mu.Lock()
	t.docs[name] = d
	t.mu.Unlock()
	return d, true, nil
}

// erase takes what was deleted by now out of the values this device wrote, if
// it is much of them. (Each device does so with its own.)
func (d *Doc) erase() error {
	keys, err := d.t.own.Keys()
	if err != nil {
		return err
	}
	for _, k := range keys {
		if !strings.HasPrefix(k, d.name+"/"+d.t.self+"-") {
			continue
		}
		b, ok, err := d.t.own.Get(k)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		d.mu.Lock()
		all, err := decode(b, d.seq)
		for i := range all {
			all[i] = all[i].forget()
		}
		now := encode(all)
		d.mu.Unlock()
		if err == nil && len(now) < len(b)*3/4 {
			if err := d.t.put(k, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *Text) load(name string) (*Doc, error) {
	keys, err := t.own.Keys()
	if err != nil {
		return nil, err
	}
	d := &Doc{t: t, name: name, seq: newSequence(), waiting: map[*writer]*section{}}
	var news []*section
	for _, k := range keys {
		of, device, ok := cutKey(k)
		if !ok || of != name {
			continue
		}
		b, ok, err := t.own.Get(k)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		all, err := decode(b, d.seq)
		if err != nil {
			d.damaged = append(d.damaged, k)
		}
		news = append(news, all...)
		if s, ok := strings.CutPrefix(device, t.self+"-"); ok {
			if i, e := strconv.Atoi(s); e == nil && i >= d.at {
				if d.at = i; len(b) > maxValue || err != nil {
					d.at++
				}
			}
		}
	}
	d.take(news)
	return d, nil
}

// Delete deletes a document on every device. Its text is erased here, and what
// another device wrote of it, on that one's next Open or Docs. Edited on another at the same time, it is there with what was written then.
func (t *Text) Delete(name string) error {
	done, err := t.enter()
	if err != nil {
		return err
	}
	defer done()
	d, err := t.open(name, false)
	if err != nil {
		return err
	}
	d.mu.Lock()
	d.settle()
	if d.seq.size > 0 {
		d.edit(0, d.seq.size, nil)
	}
	d.do(op{kind: opGone, size: 1})
	d.mu.Unlock()
	if err := errors.Join(d.Flush(), d.erase()); err != nil {
		return err // it is open still: what is not written is tried again
	}
	return d.close(false)
}

// write writes the edits to the store, a little after they were made.
func (t *Text) write(ctx context.Context) {
	defer close(t.ended)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.wake:
		}
		wait := t.opts.Every
		for wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			wait = 0
			t.mu.Lock()
			docs := slices.Collect(maps.Values(t.docs))
			t.mu.Unlock()
			for _, d := range docs {
				if err := d.Flush(); err != nil {
					wait = again
					if t.opts.OnError != nil {
						t.opts.OnError(d.name, err)
					}
				}
			}
		}
	}
}

// Close writes what is not written, and ends the sharing. After an error it is to
// be called again, before the store is shared anew: it writes what the store did
// not take, and is nil when all of the documents is on the disk (by the store's
// Flush, if it has one). From then on it does nothing.
func (t *Text) Close() error {
	t.closing.Lock()
	defer t.closing.Unlock()
	if t.saved {
		return nil
	}
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	t.uses.Wait()
	t.mu.Lock()
	docs := slices.Collect(maps.Values(t.docs))
	t.mu.Unlock()
	t.stop()
	<-t.ended
	var errs []error
	for _, d := range docs {
		errs = append(errs, d.Close())
	}
	// Its error is of what came of the first try: the next Share finds in the
	// store what is written later.
	if !t.left {
		t.left = true
		errs = append(errs, t.kv.Close())
	}
	saved := errors.Join(errs...)
	if f, ok := t.store.(flusher); ok {
		saved = errors.Join(saved, f.Flush())
	}
	t.saved = saved == nil
	return saved
}

// Doc is a document open. Its text changes by its own methods alone: others'
// edits wait for Take, so a place in it is always one in what the app shows.
type Doc struct {
	t    *Text
	name string

	closing  sync.Mutex // Close, one at a time
	flushing sync.Mutex

	mu      sync.Mutex
	seq     *sequence
	waiting map[*writer]*section // not all of it is done: what it stands on is to come
	news    [][]byte             // came since the last Take
	damaged []string             // keys that cannot be read
	at      int                  // the number of the value the next section goes to
	parts   []*part              // written to by this run; the last goes on
	ending  chan struct{}        // it is being closed, or was: closed when that is done; nil: it is open
	asked   bool                 // the app has it (Open)
}

// part is what one writer does, and where it is kept.
type part struct {
	key   string
	s     *section
	size  int // about
	dirty bool
}

func (d *Doc) String() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.seq.String()
}

// Len is the length of the text, in characters.
func (d *Doc) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.seq.size
}

// Whole reports whether all there is of the document is in it. If not, some of
// it is still to come from another device, or cannot be read.
func (d *Doc) Whole() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.waiting) == 0 && len(d.damaged) == 0
}

// Edit is an edit of the user's: del characters are deleted at pos, and ins is
// put there.
func (d *Doc) Edit(pos, del int, ins string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case d.ending != nil:
		return errClosed
	case pos < 0 || del < 0 || pos > d.seq.size || del > d.seq.size-pos:
		return fmt.Errorf("text: %d characters at %d, of %d", del, pos, d.seq.size)
	case !utf8.ValidString(ins):
		return errors.New("text: not UTF-8")
	}
	d.edit(pos, del, []rune(ins))
	return nil
}

// Set makes the text another one, for an app that has the whole of it and not
// the edits: what is the same in both is left as it is.
func (d *Doc) Set(text string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case d.ending != nil:
		return errClosed
	case !utf8.ValidString(text):
		return errors.New("text: not UTF-8")
	}
	for _, e := range compare(d.seq.String(), text) {
		d.edit(e.Pos, e.Del, []rune(e.Ins))
	}
	return nil
}

func (d *Doc) edit(pos, del int, ins []rune) {
	if del > 0 {
		d.do(op{kind: opDelete, size: 1, kills: d.seq.from(pos, del)})
	}
	for len(ins) > 0 {
		n := min(len(ins), maxOnce)
		left, right := d.seq.between(pos)
		d.do(op{kind: opInsert, size: n, left: left, right: right, text: slices.Clone(ins[:n])})
		ins, pos = ins[n:], pos+n
	}
}

// do does it, and has it written.
func (d *Doc) do(o op) {
	if n := len(d.parts); n == 0 || d.parts[n-1].size > maxValue {
		if n > 0 {
			d.at++
		}
		d.parts = append(d.parts, &part{key: d.t.key(d.name, d.at), s: &section{w: d.seq.writer(rand.Text()[:12])}})
	}
	p := d.parts[len(d.parts)-1]
	p.size += 8 + len(string(o.text)) + 8*len(o.kills)
	p.s.add(o)
	p.dirty = true
	d.seq.apply(p.s)
	select {
	case d.t.wake <- struct{}{}:
	default:
	}
}

// Take puts the others' edits that have come in the text, and gives them for
// the app to do the same with what it shows.
func (d *Doc) Take() []Edit {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.settle()
}

func (d *Doc) settle() []Edit {
	var all []*section
	ops := 0
	for _, b := range d.news {
		ss, _ := decode(b, d.seq) // one that cannot be read tells nothing new
		for _, s := range ss {
			for i := range s.ops {
				if s.ops[i].n+uint32(s.ops[i].size) > s.w.next {
					ops++
				}
			}
		}
		all = append(all, ss...)
	}
	d.news = nil
	if ops > manyOps {
		was := d.seq.String()
		d.take(all)
		return compare(was, d.seq.String())
	}
	d.seq.told = true
	d.take(all)
	out := d.seq.edits
	d.seq.told, d.seq.edits = false, nil
	return out
}

// take does what the sections say, and those that waited for it.
func (d *Doc) take(all []*section) {
	for _, s := range all {
		if w := d.waiting[s.w]; w == nil || s.end() > w.end() {
			d.waiting[s.w] = s
		}
	}
	for moved := true; moved; {
		moved = false
		names := slices.SortedFunc(maps.Keys(d.waiting), func(a, b *writer) int { return strings.Compare(a.name, b.name) })
		for _, w := range names {
			m, whole := d.seq.apply(d.waiting[w])
			moved = moved || m
			if whole {
				delete(d.waiting, w)
			}
		}
	}
}

// Flush writes the edits to the store now, and has them sent.
func (d *Doc) Flush() error {
	d.flushing.Lock()
	defer d.flushing.Unlock()
	d.mu.Lock()
	out := map[string][]byte{}
	for _, p := range d.parts {
		if p.dirty {
			p.dirty = false
			out[p.key] = encode([]*section{p.s.forget()})
		}
	}
	d.mu.Unlock()
	var errs []error
	for key, value := range out {
		if err := d.t.put(key, value); err != nil {
			errs = append(errs, err)
			d.mu.Lock()
			for _, q := range d.parts {
				q.dirty = q.dirty || q.key == key
			}
			d.mu.Unlock()
		}
	}
	d.mu.Lock()
	if n := len(d.parts); n > 1 { // those full and written are done with
		d.parts = slices.DeleteFunc(d.parts, func(p *part) bool { return !p.dirty && p != d.parts[n-1] })
	}
	d.mu.Unlock()
	return errors.Join(errs...)
}

// put adds sections to what the store has at key.
func (t *Text) put(key string, value []byte) error {
	// Written to one that has lost all, it would seem to be all there is.
	if err := t.kv.There(context.Background()); err != nil {
		return err
	}
	t.lock.Lock()
	defer t.lock.Unlock()
	was, ok, err := t.own.Get(key)
	if err != nil {
		return err
	}
	if ok {
		if value, err = join(was, value); err != nil {
			return err
		}
	}
	if err := t.own.Set(key, value); err != nil {
		return err
	}
	t.kv.Changed(key)
	return nil
}

// Close writes what is not written, and lets the document go. After an error it
// is open still.
func (d *Doc) Close() error { return d.close(true) }

// close is Close; not the app's own: only of one the app has not.
func (d *Doc) close(own bool) error {
	d.closing.Lock()
	defer d.closing.Unlock()
	d.mu.Lock()
	if d.asked && !own {
		d.mu.Unlock()
		return nil
	}
	done := make(chan struct{})
	defer close(done)
	d.ending = done
	d.mu.Unlock()
	if err := d.Flush(); err != nil {
		d.mu.Lock()
		d.ending = nil
		d.mu.Unlock()
		return err
	}
	d.t.mu.Lock()
	if d.t.docs[d.name] == d {
		delete(d.t.docs, d.name)
	}
	d.t.mu.Unlock()
	return nil
}

// compare gives the edits that make b of a.
func compare(a, b string) (out []Edit) {
	x, y := lines(a), lines(b)
	in := diff.Lines(x, y)
	pos := 0
	hunk := func(was, now [][]byte) {
		o, n := []rune(string(slices.Concat(was...))), []rune(string(slices.Concat(now...)))
		head, tail := 0, 0
		for head < min(len(o), len(n)) && o[head] == n[head] {
			head++
		}
		for tail < min(len(o), len(n))-head && o[len(o)-1-tail] == n[len(n)-1-tail] {
			tail++
		}
		if len(o) != len(n) || head < len(o) {
			out = append(out, Edit{pos + head, len(o) - head - tail, string(n[head : len(n)-tail])})
		}
		pos += len(n)
	}
	i, j := 0, 0
	for k := range x {
		if in[k] >= 0 {
			hunk(x[i:k], y[j:in[k]])
			pos += utf8.RuneCount(x[k])
			i, j = k+1, in[k]+1
		}
	}
	hunk(x[i:], y[j:])
	return out
}

func lines(s string) (out [][]byte) {
	for l := range strings.Lines(s) {
		out = append(out, []byte(l))
	}
	return out
}
