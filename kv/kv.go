// Package kv keeps the keys and values of an app's own store the same on
// several devices: tokens, settings, what an app is to remember. The store is
// any the app has (KV): a table of its database, the system's keychain, a file.
// This package keeps no values, it only syncs them.
//
//	settings, err := kv.Share(n, "settings", store, kv.Options{})
//	…
//	store.Set("theme", dark)   // the app's own way
//	settings.Changed("theme")  // or, of one deleted, settings.Deleted("theme")
//
// What came from another device is put with the store's Set and Delete.
//
// Of a value changed on two devices apart the later one stays; what becomes of
// the other, Options.Conflict says. Values come one by one: what has to change together (a server's
// address and its key) is to be one value.
package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/disk"
)

// MaxValue is the length of the longest value synced; a longer one is told of
// (yggsync.Config.OnError) and stays on its device.
const MaxValue = 1 << 20

// KV is the app's store. It is called from several goroutines, though never by
// two that change it. An error is never to look like a key that is not there:
// that is one deleted, on every device. A store that is not there now gives
// yggsync.ErrAway.
//
// Set and Delete return when the change is on the disk; or the store has a
// Flush() error, that waits for all there was before it.
type KV interface {
	// Get is the value of key; ok: there is one.
	Get(key string) (value []byte, ok bool, err error)
	// Set gives key a value, whole or not at all.
	Set(key string, value []byte) error
	// Delete takes key out; one that is not there is no error.
	Delete(key string) error
	// Keys are all the keys there are.
	Keys() ([]string, error)
}

// Timed is a KV that knows when its values were changed. Of two changed apart
// the later one stays: with no Timed, a change counts from when it was told of
// (Changed), or found by a Scan, which may be long after it.
type Timed interface {
	KV
	// Modified is when the value of key was set; the zero time: not known.
	Modified(key string) (time.Time, error)
	// SetAt is Set of a value another device set at that time, to be given by
	// Modified from then on (to the millisecond).
	SetAt(key string, value []byte, at time.Time) error
}

// Options are a Store's.
type Options struct {
	// Conflict is what becomes of the earlier of two values changed apart; the
	// later one takes the key at once in any case. Best the same on all the
	// devices.
	Conflict Conflict
	// Rule, if set, says it for each key.
	Rule func(key string) Conflict
	// Resolver, if set, makes one value of two by itself, whatever it takes: a
	// program, a neural network, a question to the user. now is the value in
	// place, earlier the other. It works on what waits (Ask, that Newest then
	// means too), one at a time, and holds nothing up. It is needed on one of
	// the devices only. After an error the two go on waiting (Conflicts).
	Resolver func(ctx context.Context, key string, now, earlier []byte) ([]byte, error)
	// Merge makes one value of two at once, before any of that, from the value
	// both came from too; see yggsync.Options. It is to be quick. It is
	// to be set on all the devices or on none. With it, the core keeps past
	// values in files of its own, as they are.
	Merge func(key string, base, earlier, later []byte) ([]byte, error)
	// Form is how the values are kept on the other devices, if in another way
	// than here (nil: as here).
	Form *Form
	// Lock, if set, is held while a value is looked at and put in its place.
	// An app that makes its own changes under it has none written over that
	// was made at that very moment.
	Lock sync.Locker
	// Anew: the store lost its values, or is another one: what it has not is
	// taken from the other devices, not deleted there. A store with nothing in
	// it, that had something the last time, is taken for lost without it: to
	// delete all, do it while it is shared (Deleted). One that is lost in part
	// nobody can tell from one whose keys were deleted.
	Anew bool
}

// Store is an app's KV, shared.
type Store struct {
	node *yggsync.Node
	name string
	src  source
	opts Options

	unsolved chan struct{} // there may be something for the Resolver
	solving  chan struct{} // it has ended

	mu      sync.Mutex
	changed map[string]bool // keys told of: whether as deleted
	left    map[string]bool // so of names, that the core could not look at yet
	wake    chan struct{}
	noted   map[string]bool // left as the disk has it
	stop    context.CancelFunc
	stopped chan struct{}
	close   func() error // once

	useMu sync.Mutex
	over  bool           // Close was called
	uses  sync.WaitGroup // of enter
}

// ErrClosed: the Store was closed (Close). The app's own store is not used any more.
var ErrClosed = errors.New("kv: it is closed")

// enter begins something the app asked for, that Close is to wait for.
func (s *Store) enter() (done func(), err error) {
	s.useMu.Lock()
	defer s.useMu.Unlock()
	if s.over {
		return nil, ErrClosed
	}
	s.uses.Add(1)
	return s.uses.Done, nil
}

// Share keeps store the same on all the devices that share one of that name.
// What was changed in it since the last time is found at once. A store that had
// something the last time has to be there: if its Keys fail, that is the error
// (yggsync.ErrAway too), for one that lost its values cannot be told from one
// that has them. Nothing is shared then, sent or deleted: Share it again later.
// One with nothing in it is taken for lost, and its values come back from the other
// devices, unless Deleted told of all it had. Whether it did may not be known, for
// the file that says so (kv/ in yggsync.Config.Dir) is damaged: that is an error,
// and nothing is shared. Options.Anew then has the values come back.
func Share(n *yggsync.Node, name string, store KV, opts Options) (*Store, error) {
	if opts.Lock == nil {
		opts.Lock = new(sync.Mutex)
	}
	if opts.Resolver != nil && opts.Conflict == Newest {
		opts.Conflict = Ask
	}
	flush, flushes := store.(flusher)
	if opts.Form == nil {
		opts.Form = new(Form)
	} else {
		in := formed{store, opts.Form.whole()}
		store = in
		if t, ok := in.KV.(Timed); ok {
			store = formedTimed{in, t}
		}
	}
	form := opts.Form.whole()
	opts.Form = &form
	own := source{
		kv: store, lock: opts.Lock, times: &times{at: map[string]timeOf{}, awaited: map[string]bool{}}, unsolved: make(chan struct{}, 1),
		ready: new(atomic.Bool), unasked: new(atomic.Bool),
	}
	var src yggsync.Source = own
	if flushes {
		src = flushing{own, flush}
	}
	told, damaged, err := readTold(n, name)
	if err != nil {
		return nil, err
	}
	o := yggsync.Options{Copy: opts.copy, Merge: form.merge(opts.Merge), Anew: opts.Anew}
	if err := n.Share(name, src, o); err != nil {
		return nil, err
	}
	unshare := n.Unsharer(name)
	if known := n.Items(name); len(known) > 0 {
		keys, err := store.Keys()
		if err != nil {
			return nil, errors.Join(fmt.Errorf("kv: whether %q has what it had is not known: %w", name, err), unshare())
		}
		if len(keys) == 0 && damaged != nil {
			return nil, errors.Join(fmt.Errorf("kv: whether all of %q was deleted or lost is not known: %w", name, damaged), unshare())
		}
		deleted := !slices.ContainsFunc(known, func(it yggsync.Item) bool { return !told[it.Key] })
		if len(keys) == 0 && !deleted { // lost
			o.Anew = true
			if err := unshare(); err != nil {
				return nil, err
			}
			if err := n.Share(name, src, o); err != nil {
				return nil, err
			}
			unshare = n.Unsharer(name)
		}
	}
	if damaged != nil { // the first look finds all without it
		if err := n.Within(func() error { return os.Remove(toldFile(n, name)) }); err != nil {
			return nil, errors.Join(err, unshare())
		}
	}
	own.ready.Store(true)
	ctx, stop := context.WithCancel(context.Background())
	s := &Store{
		node: n, name: name, src: own, opts: opts, unsolved: own.unsolved, solving: make(chan struct{}), changed: map[string]bool{}, wake: make(chan struct{}, 1),
		stop: stop, stopped: make(chan struct{}), left: map[string]bool{}, noted: told,
	}
	if len(told) > 0 {
		s.again(told)
	}
	s.close = sync.OnceValue(func() error {
		s.useMu.Lock()
		s.over = true
		s.useMu.Unlock()
		s.stop()
		s.uses.Wait()
		<-s.solving
		<-s.stopped
		err := s.tell() // a key deleted just now is one deleted
		return errors.Join(err, unshare())
	})
	go s.look(ctx)
	// What could not be read is told to Config.OnError, and looked at again.
	_ = s.Scan(ctx)
	go s.solve(ctx)
	return s, nil
}

// Changed tells that the app has set these keys. It does not wait, and may be
// called from anywhere, the store's own Set too. Without it a change is found by
// the next Scan. What cannot be looked at now, for the store does not let it be
// read, is tried again, after another Share too.
func (s *Store) Changed(keys ...string) { s.told(keys, false) }

// Deleted is Changed of keys the app has deleted. Told of by Changed they are
// deleted on the other devices too; but if the store could not be read until the
// end, and has nothing in it at the next Share, only this tells that it is not lost.
func (s *Store) Deleted(keys ...string) { s.told(keys, true) }

func (s *Store) told(keys []string, deleted bool) {
	s.mu.Lock()
	for _, k := range keys {
		s.changed[k] = deleted
	}
	s.mu.Unlock()
	s.soon()
}

func (s *Store) soon() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// again has these names looked at once more.
func (s *Store) again(names map[string]bool) {
	s.leave(names)
	s.soon()
}

// leave keeps these for the next look, unless something newer is told of them.
func (s *Store) leave(names map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for n, deleted := range names {
		if _, ok := s.left[n]; !ok {
			s.left[n] = deleted
		}
	}
}

var againFirst, againLast = time.Second, 10 * time.Minute // from one try to the next

func (s *Store) look(ctx context.Context) {
	defer close(s.stopped)
	wait := againFirst
	timer := time.NewTimer(wait)
	defer timer.Stop()
	failed := false
	for {
		timer.Stop()
		if failed && s.node.Waiting(s.name) {
			// The core sends nothing of a store that was away before it has seen all of
			// it. Told to Config.OnError.
			_ = s.Scan(ctx)
		}
		if failed = s.tell() != nil || failed && s.node.Waiting(s.name); !failed {
			wait = againFirst
		} else {
			timer.Reset(wait)
			wait = min(2*wait, againLast)
		}
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-timer.C:
		}
	}
}

// tell has the core look at what was told of. An error: at some of it, it could
// not, and that is noted on the disk: a store with nothing in it by then is not a
// lost one. One call at a time.
func (s *Store) tell() error {
	s.mu.Lock()
	for k, deleted := range s.changed {
		n, err := s.opts.Form.name(k)
		if errors.Is(err, yggsync.ErrIgnored) {
			continue
		}
		if err != nil {
			n = noName + k
		}
		s.left[n] = deleted
	}
	clear(s.changed)
	names := maps.Clone(s.left)
	clear(s.left)
	s.mu.Unlock()
	if len(names) == 0 && len(s.noted) == 0 {
		return nil
	}
	ctx := context.Background()
	err := s.node.Changed(ctx, s.name, slices.Sorted(maps.Keys(names))...) // told to Config.OnError
	// Shared no more, or what was seen is not on the disk: all of it is left.
	none := err != nil && s.node.Changed(ctx, s.name) != nil
	maps.DeleteFunc(names, func(n string, _ bool) bool { return !none && s.settled(n, err) })
	if len(names) == 0 {
		return s.note(names)
	}
	s.leave(names)
	err = errors.Join(fmt.Errorf("kv: %d changes in %q are not taken yet", len(names), s.name), err)
	return errors.Join(err, s.note(names))
}

// settled is whether the core knows what became of a name, after a look at it
// that gave err (of that name or another).
func (s *Store) settled(name string, err error) bool {
	it, no := s.src.Stat(name)
	known, ok := s.node.Item(s.name, name)
	switch {
	case errors.Is(no, fs.ErrNotExist):
		return !ok
	case errors.Is(no, yggsync.ErrRefused) || errors.Is(no, yggsync.ErrIgnored):
		return true // told of, or not for the others
	}
	return no == nil && (err == nil || ok && known.Stamp == it.Stamp)
}

// toldFile has the names told of that the core has not looked at: whether each was
// told of as deleted.
func toldFile(n *yggsync.Node, name string) string {
	h := sha256.Sum256([]byte(name))
	return filepath.Join(n.Dir(), "kv", hex.EncodeToString(h[:12])+"-told.json") // Node.Forget deletes it by this name
}

func readTold(n *yggsync.Node, name string) (told map[string]bool, damaged, err error) {
	b, err := os.ReadFile(toldFile(n, name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if err := json.Unmarshal(b, &told); err != nil || len(told) == 0 {
		return nil, errors.Join(fmt.Errorf("%s is damaged", toldFile(n, name)), err), nil
	}
	return told, nil, nil
}

func (s *Store) note(names map[string]bool) error {
	if maps.Equal(names, s.noted) {
		return nil
	}
	file := toldFile(s.node, s.name)
	err := s.node.Within(func() error { // after its Close the folder may be another's
		if len(names) == 0 {
			if err := os.Remove(file); !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			return nil
		}
		b, err := json.Marshal(names)
		if err == nil {
			err = os.MkdirAll(filepath.Dir(file), 0o700)
		}
		if err == nil {
			err = disk.Write(file, b)
		}
		return err
	})
	if err == nil {
		s.noted = names
	}
	return err
}

// Scan reads the whole store for changes not told of. Not to be called with
// Options.Lock held, nor from the store's own methods.
func (s *Store) Scan(ctx context.Context) error { return s.node.Scan(ctx, s.name) }

// Close ends the sharing: the store is not used any more when it returns. An
// error may be of changes told of that could not be looked at (Changed): the next
// Share does. Called again it gives the same error, and does nothing to one
// shared since under the same name.
func (s *Store) Close() error { return s.close() }

// source is a KV as the core sees it. A value's Stamp is its hash.
type source struct {
	kv       KV
	lock     sync.Locker
	times    *times
	unsolved chan struct{}
	unasked  *atomic.Bool // the Resolver could not be asked: what waits was not seen
	ready    *atomic.Bool // Share has seen that the store has what it had
}

// there is nil when the store may be asked: one that is lost would tell a
// device in touch already that all of it was deleted.
func (s source) there() error {
	if !s.ready.Load() {
		return yggsync.ErrAway
	}
	return nil
}

type flusher interface{ Flush() error }

type flushing struct {
	source
	flusher
}

func item(key string, value []byte) (yggsync.Item, error) {
	if len(value) > MaxValue {
		return yggsync.Item{}, yggsync.ErrRefused
	}
	h := sha256.Sum256(value)
	return yggsync.Item{Key: key, Size: int64(len(value)), Stamp: hex.EncodeToString(h[:])}, nil
}

func (s source) get(key string) (yggsync.Item, []byte, error) {
	if err := s.there(); err != nil {
		return yggsync.Item{}, nil, err
	}
	b, ok, err := s.kv.Get(key)
	if err == nil && !ok {
		err = fs.ErrNotExist
	}
	if err != nil {
		return yggsync.Item{}, nil, err
	}
	it, err := item(key, b)
	if t, ok := s.kv.(Timed); ok && err == nil {
		var at time.Time
		if at, err = t.Modified(key); err == nil && !at.IsZero() {
			it.Modified = at.UnixMilli()
		}
	} else if err == nil {
		it.Modified = s.times.of(key, it.Stamp)
	}
	return it, b, err
}

func (s source) List(ctx context.Context) ([]yggsync.Item, error) {
	if err := s.there(); err != nil {
		return nil, err
	}
	keys, err := s.kv.Keys()
	if err != nil {
		return nil, err
	}
	out := make([]yggsync.Item, 0, len(keys))
	for _, k := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// One that cannot be read, or went since, the core looks at by itself.
		it, _, err := s.get(k)
		if err != nil {
			it = yggsync.Item{Key: k}
		}
		out = append(out, it)
	}
	if s.unasked.Swap(false) {
		s.ask()
	}
	return out, nil
}

func (s source) Stat(key string) (yggsync.Item, error) {
	it, _, err := s.get(key)
	return it, err
}

type content struct{ *bytes.Reader }

func (content) Close() error { return nil }

func (s source) Open(key string) (yggsync.Content, error) {
	_, b, err := s.get(key)
	if err != nil {
		return nil, err
	}
	return content{bytes.NewReader(bytes.Clone(b))}, nil
}

// asWas is nil if key is as it was with the stamp old. s.lock is held.
func (s source) asWas(key, old string) error {
	if err := s.there(); err != nil {
		return err
	}
	b, ok, err := s.kv.Get(key)
	if err != nil {
		return err
	}
	now := ""
	if ok {
		h := sha256.Sum256(b)
		now = hex.EncodeToString(h[:])
	}
	if now != old {
		return yggsync.ErrChanged
	}
	return nil
}

var _, _ yggsync.Chooser = source{}, flushing{}

// Takes is for yggsync.Chooser: a film from a folder is not to be fetched for
// nothing.
func (s source) Takes(it yggsync.Item) error {
	if it.Size > MaxValue || it.Meta != "" {
		return yggsync.ErrRefused
	}
	return nil
}

func (s source) Put(it yggsync.Item, r io.Reader, old string) (yggsync.Item, error) {
	if err := s.Takes(it); err != nil {
		return yggsync.Item{}, err
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return yggsync.Item{}, err
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	if err := s.asWas(it.Key, old); err != nil {
		return yggsync.Item{}, err
	}
	now, err := item(it.Key, b)
	if err != nil {
		return yggsync.Item{}, err
	}
	now.Modified = it.Modified
	if err := s.setAt(it.Key, b, it.Modified); err != nil {
		return yggsync.Item{}, err
	}
	if IsConflict(it.Key) || s.times.await(it.Key, false) {
		s.ask()
	}
	return now, nil
}

// ask has solve look at what waits.
func (s source) ask() {
	select {
	case s.unsolved <- struct{}{}:
	default:
	}
}

func (s source) Remove(key, old string) error {
	s.lock.Lock()
	defer s.lock.Unlock()
	if err := s.asWas(key, old); err != nil {
		return err
	}
	return s.kv.Delete(key)
}
