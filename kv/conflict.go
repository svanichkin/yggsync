package kv

import (
	"bytes"
	"cmp"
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
	"github.com/svanichkin/yggsync/internal/solve"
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

func beside(key string, at int64) string { return besideNth(key, at, 1) }

func besideNth(key string, at int64, n int) string {
	nth := ""
	if n > 1 {
		nth = fmt.Sprint(" ", n)
	}
	return key + " (conflict " + time.UnixMilli(at).UTC().Format("2006-01-02 15-04-05") + nth + ")"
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
	return fmt.Sprintf("%s%d-%d-%.8s/%s", Prefix, earlier.Modified, later.Modified, earlier.ID, earlier.Key)
}

// Unresolved is a value that waits.
type Unresolved struct {
	Key     string    // whose it was
	Earlier []byte    // the value that waits; the later one is at Key
	At      time.Time // when it was changed

	at    string // where it is kept, a name (Form)
	name  string // of Key
	when  int64  // At
	later int64  // when the later one was changed
	now   string // the stamp of the value at Key, "" for none
}

// Conflicts are the values that wait, the oldest first; the same ones on
// every device. Resolve decides on one. An error may be of some alone, that could not be
// read: the others are given with it.
func (s *Store) Conflicts() ([]Unresolved, error) {
	done, err := s.enter()
	if err != nil {
		return nil, err
	}
	defer done()
	return s.conflicts()
}

func (s *Store) conflicts() ([]Unresolved, error) {
	keys, err := s.src.kv.Keys()
	if err != nil {
		return nil, err
	}
	var out []Unresolved
	var errs []error
	for _, k := range keys {
		times, name, ok := strings.Cut(strings.TrimPrefix(k, Prefix), "/")
		a, b, ok2 := strings.Cut(times, "-")
		b, _, ok3 := strings.Cut(b, "-") // then what it is
		earlier, err1 := strconv.ParseInt(a, 10, 64)
		later, err2 := strconv.ParseInt(b, 10, 64)
		if !IsConflict(k) || !ok || !ok2 || !ok3 || err1 != nil || err2 != nil {
			continue
		}
		v, ok, err := s.src.kv.Get(k)
		if err == nil && !ok {
			continue
		}
		key := ""
		if err == nil {
			key, err = s.opts.Form.key(name)
		}
		if err == nil {
			v, err = s.opts.Form.decode(key, v)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%q: %w", k, err))
			continue
		}
		now := ""
		if b, ok, err := s.src.kv.Get(name); err == nil && ok { // else Resolve is told why
			now = stampOf(b)
		}
		out = append(out, Unresolved{key, v, time.UnixMilli(earlier), k, name, earlier, later, now})
	}
	slices.SortFunc(out, func(a, b Unresolved) int {
		return cmp.Or(cmp.Compare(a.when, b.when), strings.Compare(a.at, b.at))
	})
	return out, errors.Join(errs...)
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
// another device, it is fs.ErrNotExist. Earlier and Value are yggsync.ErrChanged if the
// value at Key is not what it was when Conflicts was called: call that again.
func (s *Store) Resolve(c Unresolved, a Answer) error {
	done, err := s.enter()
	if err != nil {
		return err
	}
	defer done()
	if err := s.node.Settled(context.Background(), s.name, c.name); err != nil {
		return err
	}
	return s.resolve(c, a, nil)
}

// answered is what a Resolver's answer was made of: the value in place, by its stamp,
// and the contents of the two.
type answered struct {
	stamp string
	of    [2]string
}

func (s *Store) resolve(c Unresolved, a Answer, as *answered) error {
	key, name, value := c.Key, c.name, a.value
	switch a.kind {
	case 1:
		value = c.Earlier
	case 2:
		value = c.Earlier
	}
	var data []byte
	nameNth := func(nth int) (err error) { // two of one second are not to have one name
		key = besideNth(c.Key, c.At.UnixMilli(), nth)
		if name, err = s.opts.Form.name(key); err == nil { // else there can be no such key
			data, err = s.opts.Form.encode(key, value)
		}
		return err
	}
	var err error
	switch a.kind {
	case 0:
	case 2:
		err = nameNth(1)
	default:
		data, err = s.opts.Form.encode(key, value)
	}
	if err != nil {
		return err
	}
	set := false
	err = func() error {
		s.opts.Lock.Lock()
		defer s.opts.Lock.Unlock()
		if _, ok, err := s.src.kv.Get(c.at); err != nil || !ok {
			return errors.Join(err, map[bool]error{true: fs.ErrNotExist}[err == nil])
		}
		switch {
		case as != nil:
			if err := s.src.asWas(c.name, as.stamp); err != nil {
				return err
			}
		case a.kind == Earlier.kind || a.kind == Value(nil).kind:
			err := s.src.asWas(c.name, c.now)
			if errors.Is(err, yggsync.ErrChanged) { // or it was put there by a try before
				err = s.src.asWas(c.name, stampOf(data))
			}
			if err != nil {
				return err
			}
		}
		if a.kind != 0 {
			at := time.Now().UnixMilli()
			if as != nil {
				at = c.later + 1 // over the two, by the clocks they were changed by
			}
			for nth := 2; a.kind == 2; nth++ {
				was, ok, err := s.src.kv.Get(name)
				if err != nil {
					return err
				}
				if !ok || bytes.Equal(was, data) {
					break
				}
				if err := nameNth(nth); err != nil {
					return err
				}
			}
			if len(data) > MaxValue {
				return yggsync.ErrRefused
			}
			set = true // or it may be, for all the error
			if err := s.src.setAt(name, data, at); err != nil {
				return err
			}
		}
		return s.src.kv.Delete(c.at)
	}()
	if err != nil && !set {
		return err
	}
	var err2 error
	if as != nil && set {
		it, no := item(name, data)
		err2 = errors.Join(no, s.node.Answered(context.Background(), s.name, it, as.of))
	}
	if err2 = errors.Join(err2, s.node.Changed(context.Background(), s.name, name, c.at)); err2 != nil {
		s.again(map[string]bool{name: false, c.at: err == nil})
		err = errors.Join(err, err2)
	}
	return err
}

func (s *Store) answer(ctx context.Context, c Unresolved) error {
	if err := s.node.Settled(ctx, s.name, c.name); err != nil {
		return err
	}
	it, data, err := s.src.get(c.name)
	if err != nil {
		return err
	}
	s.src.times.await(c.name, true)
	known, ok := s.node.Item(s.name, c.name)
	waits, there := s.node.Item(s.name, c.at)
	if ok && there && slices.Contains(known.Of[:], waits.ID) { // it has an answer: another device's, may be
		s.src.times.await(c.name, false)
		return s.resolve(c, Later, nil)
	}
	if !ok || known.Modified < c.later {
		return nil // the later value is on its way: Put tells
	}
	s.src.times.await(c.name, false)
	if known.Stamp != it.Stamp { // the app has changed it, and not told
		_ = s.node.Changed(ctx, s.name, c.name)
		return yggsync.ErrChanged
	}
	if !there {
		return yggsync.ErrChanged // the core is to look at it yet
	}
	of := [2]string{known.ID, waits.ID}
	return s.src.unsolved.Once(c.at, of, func() error {
		now, err := s.opts.Form.decode(c.Key, data)
		if err != nil {
			return err
		}
		v, err := s.opts.Resolver(ctx, c.Key, now, c.Earlier)
		if err != nil {
			return solve.NoAnswer{Err: err}
		}
		err = s.resolve(c, Value(v), &answered{it.Stamp, of})
		if errors.Is(err, yggsync.ErrRefused) { // no value for this key
			err = solve.NoAnswer{Err: err}
		}
		return err
	})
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
	return s.kv.setAt(key, value, time.UnixMilli(at))
}
