// Package kv keeps the keys and values of an app's own store the same on
// several devices: tokens, settings, what an app is to remember. The store is
// any the app has (KV): a table of its database, the system's keychain, a file.
// This package keeps no values, it only syncs them.
//
//	settings, err := kv.Share(n, "settings", store, kv.Options{})
//	…
//	store.Set("theme", dark)   // the app's own way
//	settings.Changed("theme")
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
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync"
	"sync/atomic"
	"time"

	"github.com/svanichkin/yggsync"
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
	// delete all, do it while it is shared (Changed). One that is lost in part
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
	changed map[string]bool
	wake    chan struct{}
	stop    context.CancelFunc
	stopped chan struct{}
	close   func() error // once
}

// Share keeps store the same on all the devices that share one of that name.
// What was changed in it since the last time is found at once. A store that had
// something the last time has to be there: if its Keys fail, that is the error
// (yggsync.ErrAway too), for one that lost its values cannot be told from one
// that has them. Nothing is shared then, sent or deleted: Share it again later.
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
		ready: new(atomic.Bool),
	}
	var src yggsync.Source = own
	if flushes {
		src = flushing{own, flush}
	}
	o := yggsync.Options{Copy: opts.copy, Merge: form.merge(opts.Merge), Anew: opts.Anew}
	if err := n.Share(name, src, o); err != nil {
		return nil, err
	}
	unshare := n.Unsharer(name)
	if len(n.Items(name)) > 0 {
		keys, err := store.Keys()
		if err != nil {
			return nil, errors.Join(fmt.Errorf("kv: whether %q has what it had is not known: %w", name, err), unshare())
		}
		if len(keys) == 0 { // lost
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
	own.ready.Store(true)
	ctx, stop := context.WithCancel(context.Background())
	s := &Store{
		node: n, name: name, src: own, opts: opts, unsolved: own.unsolved, solving: make(chan struct{}), changed: map[string]bool{}, wake: make(chan struct{}, 1),
		stop: stop, stopped: make(chan struct{}),
	}
	s.close = sync.OnceValue(func() error {
		s.stop()
		<-s.stopped
		<-s.solving
		return unshare()
	})
	go s.look(ctx)
	// What could not be read is told to Config.OnError, and looked at again.
	_ = s.Scan(ctx)
	go s.solve(ctx)
	return s, nil
}

// Changed tells that the app has set or deleted these keys. It does not wait,
// and may be called from anywhere, the store's own Set too. Without it a
// change is found by the next Scan.
func (s *Store) Changed(keys ...string) {
	s.mu.Lock()
	for _, k := range keys {
		s.changed[k] = true
	}
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Store) look(ctx context.Context) {
	defer close(s.stopped)
	for {
		select {
		case <-ctx.Done():
			s.tell() // a key deleted just now is one deleted
			return
		case <-s.wake:
			s.tell()
		}
	}
}

func (s *Store) tell() {
	s.mu.Lock()
	var keys []string
	for k := range s.changed {
		n, err := s.opts.Form.name(k)
		if errors.Is(err, yggsync.ErrIgnored) {
			continue
		}
		if err != nil {
			n = noName + k
		}
		keys = append(keys, n)
	}
	clear(s.changed)
	s.mu.Unlock()
	if len(keys) > 0 {
		_ = s.node.Changed(context.Background(), s.name, keys...) // told to Config.OnError
	}
}

// Scan reads the whole store for changes not told of. Not to be called with
// Options.Lock held, nor from the store's own methods.
func (s *Store) Scan(ctx context.Context) error { return s.node.Scan(ctx, s.name) }

// Close ends the sharing: the store is not used any more when it returns. Called
// again it gives the same error, and does nothing to one shared since under the
// same name.
func (s *Store) Close() error { return s.close() }

// source is a KV as the core sees it. A value's Stamp is its hash.
type source struct {
	kv       KV
	lock     sync.Locker
	times    *times
	unsolved chan struct{}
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

func (s source) Put(it yggsync.Item, r io.Reader, old string) (yggsync.Item, error) {
	if it.Size > MaxValue || it.Meta != "" {
		return yggsync.Item{}, yggsync.ErrRefused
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
		select {
		case s.unsolved <- struct{}{}:
		default:
		}
	}
	return now, nil
}

func (s source) Remove(key, old string) error {
	s.lock.Lock()
	defer s.lock.Unlock()
	if err := s.asWas(key, old); err != nil {
		return err
	}
	return s.kv.Delete(key)
}
