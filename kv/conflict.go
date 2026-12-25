package kv

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/svanichkin/yggsync"
)

// Conflict is what becomes of the earlier of two values of a key changed on
// two devices apart.
type Conflict int

const (
	// Newest: it is gone.
	Newest Conflict = iota
	// Ask: it waits, on every device, until one of them decides (Conflicts,
	// Resolve).
	Ask
	// KeepBoth: it is put beside, at "key (conflict 2026-12-25 14-30-05)".
	KeepBoth
)

// Waiting values are kept in the app's own store too, at keys that begin with
// Prefix: the app does not show them as its own (IsConflict). They are where a
// folder (package folder) keeps its own, for the two to be shared as one.
const Prefix = ".yggsync/conflicts/"

// IsConflict reports whether key is of a value that waits to be resolved.
func IsConflict(key string) bool { return strings.HasPrefix(key, Prefix) }

func beside(key string, at int64) string {
	return key + " (conflict " + time.UnixMilli(at).UTC().Format("2006-01-02 15-04-05") + ")"
}

// answers reports whether they are of Resolvers. Of one and the same time are
// two answers to one conflict; a millisecond after the version in place is the
// answer given to it, when it came here before that version was settled.
func answers(earlier, later yggsync.Item) bool {
	d := later.Modified - earlier.Modified
	return d == 0 || d == 1
}

// copy is yggsync.Options.Copy.
func (o Options) copy(earlier, later yggsync.Item) string {
	if IsConflict(earlier.Key) {
		return ""
	}
	rule := o.Conflict
	if o.Rule != nil {
		if key, err := o.Form.key(earlier.Key); err == nil {
			rule = o.Rule(key)
		}
	}
	if rule == Newest {
		return ""
	}
	if rule == KeepBoth {
		if n := o.Form.beside(earlier.Key, earlier.Modified); n != "" {
			return n
		} // no key for it: it waits
	}
	if answers(earlier, later) {
		return ""
	}
	return fmt.Sprint(Prefix, earlier.Modified, "-", later.Modified, "/", earlier.Key)
}

// Unresolved is a value that waits.
type Unresolved struct {
	Key     string    // whose it was
	Earlier []byte    // the value that waits; the later one is at Key
	At      time.Time // when it was changed

	at   string // where it is kept, a name (Form)
	name string // of Key
	both int64  // the time of an answer
}

// Conflicts are the values that wait, the oldest first; the same ones on
// every device. Resolve decides on one.
func (s *Store) Conflicts() ([]Unresolved, error) {
	keys, err := s.src.kv.Keys()
	if err != nil {
		return nil, err
	}
	var out []Unresolved
	for _, k := range keys {
		times, name, ok := strings.Cut(strings.TrimPrefix(k, Prefix), "/")
		a, b, ok2 := strings.Cut(times, "-")
		earlier, err1 := strconv.ParseInt(a, 10, 64)
		later, err2 := strconv.ParseInt(b, 10, 64)
		if !IsConflict(k) || !ok || !ok2 || err1 != nil || err2 != nil {
			continue
		}
		v, ok, err := s.src.kv.Get(k)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		key, err := s.opts.Form.key(name)
		if err == nil {
			v, err = s.opts.Form.decode(key, v)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, Unresolved{key, v, time.UnixMilli(earlier), k, name, later + 1})
	}
	slices.SortFunc(out, func(a, b Unresolved) int { return strings.Compare(a.at, b.at) })
	return out, nil
}

// Answer is what to do with a value that waits.
type Answer struct {
	kind  int
	value []byte
}

var (
	Later   = Answer{kind: 0} // leave the one in place
	Earlier = Answer{kind: 1} // put the one that waits in its place
	Both    = Answer{kind: 2} // leave it, and put the other beside, as KeepBoth
)

// Value is an answer of one's own: a value in place of both.
func Value(v []byte) Answer { return Answer{3, v} }

// Resolve ends a conflict on every device. Of one resolved already, here or on
// another device, it is fs.ErrNotExist.
func (s *Store) Resolve(c Unresolved, a Answer) error {
	if err := s.node.Changed(context.Background(), s.name); err != nil { // closed: the store is not used any more
		return err
	}
	return s.resolve(c, a, nil)
}

func (s *Store) resolve(c Unresolved, a Answer, as func() error) error {
	key, name, value := c.Key, c.name, a.value
	switch a.kind {
	case 1:
		value = c.Earlier
	case 2:
		key, value = beside(c.Key, c.At.UnixMilli()), c.Earlier
		var err error
		if name, err = s.opts.Form.name(key); err != nil {
			return err // there can be no such key
		}
	}
	var data []byte
	if a.kind != 0 {
		var err error
		if data, err = s.opts.Form.encode(key, value); err != nil {
			return err
		}
	}
	err := func() error {
		s.opts.Lock.Lock()
		defer s.opts.Lock.Unlock()
		if _, ok, err := s.src.kv.Get(c.at); err != nil || !ok {
			return errors.Join(err, map[bool]error{true: fs.ErrNotExist}[err == nil])
		}
		if as != nil {
			if err := as(); err != nil {
				return err
			}
		}
		if a.kind != 0 {
			at := time.Now().UnixMilli()
			if as != nil {
				at = c.both
			}
			if len(data) > MaxValue {
				return yggsync.ErrRefused
			}
			if err := s.src.setAt(name, data, at); err != nil {
				return err
			}
		}
		return s.src.kv.Delete(c.at)
	}()
	if err != nil {
		return err
	}
	err = s.node.Changed(context.Background(), s.name, name, c.at)
	if err != nil {
		s.again(map[string]bool{name: false, c.at: true})
	}
	return err
}

// solve has the Resolver answer what waits.
func (s *Store) solve(ctx context.Context) {
	defer close(s.solving)
	if s.opts.Resolver == nil {
		return
	}
	for {
		all, _ := s.Conflicts() // an error of the store's: the next time
		for _, c := range all {
			for range 10 { // a key changed all the time is left for later
				if err := s.answer(ctx, c); ctx.Err() != nil || !errors.Is(err, yggsync.ErrChanged) {
					break
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-s.unsolved:
		}
	}
}

func (s *Store) answer(ctx context.Context, c Unresolved) error {
	it, data, err := s.src.get(c.name)
	if err != nil {
		return err // deleted since: the user is to say
	}
	s.src.times.await(c.name, true)
	if known, ok := s.node.Item(s.name, c.name); !ok || known.Modified < c.both-1 {
		return nil // the later value is on its way: Put tells
	} else if known.Modified == c.both && s.src.times.of(c.name, known.Stamp) == c.both { // another device's Resolver has answered
		s.src.times.await(c.name, false)
		return s.resolve(c, Later, nil)
	} else if known.Stamp != it.Stamp { // the app has changed it, and not told
		_ = s.node.Changed(ctx, s.name, c.name)
		return yggsync.ErrChanged
	}
	s.src.times.await(c.name, false)
	now, err := s.opts.Form.decode(c.Key, data)
	if err != nil {
		return err
	}
	v, err := s.opts.Resolver(ctx, c.Key, now, c.Earlier)
	if err != nil {
		return err
	}
	return s.resolve(c, Value(v), func() error { return s.src.asWas(c.name, it.Stamp) })
}

// times are of values set by this package, not the app: a store may keep none.
type times struct {
	mu sync.Mutex
	at map[string]timeOf
	// awaited are the keys of conflicts that came before the later value did.
	awaited map[string]bool
}

type timeOf struct {
	stamp string
	at    int64
}

func (t *times) of(key, stamp string) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if v, ok := t.at[key]; ok && v.stamp == stamp {
		return v.at
	}
	return 0
}

// await notes that the key is awaited or not, and tells whether it was.
func (t *times) await(key string, yes bool) (was bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	was = t.awaited[key]
	if delete(t.awaited, key); yes {
		t.awaited[key] = true
	}
	return was
}

// setAt sets a value with the time it was changed at. s.lock is held.
func (s source) setAt(key string, value []byte, at int64) error {
	it, err := item(key, value)
	if err != nil {
		return err
	}
	s.times.mu.Lock()
	s.times.at[key] = timeOf{it.Stamp, at}
	s.times.mu.Unlock()
	if t, ok := s.kv.(Timed); ok {
		return t.SetAt(key, value, time.UnixMilli(at))
	}
	return s.kv.Set(key, value)
}
