package kv

import (
	"errors"
	"sync"
	"time"

	"github.com/svanichkin/yggsync"
)

// guarded is the app's store, that notes when it was away. What it has afterwards may be
// not what it had: nothing is said of it until a look at all of it (List) has seen
// whether it is lost.
type guarded struct {
	kv    KV
	timed Timed // nil: it does not know the times

	mu   sync.Mutex
	no   error // why what it has is not known; nil: it is what it had, but for changes
	gone int   // times it was away
}

func guard(store KV, no error) *guarded {
	t, _ := store.(Timed)
	return &guarded{kv: store, timed: t, no: no}
}

func (g *guarded) note(err error) error {
	if errors.Is(err, yggsync.ErrAway) {
		g.away(err)
	}
	return err
}

func (g *guarded) away(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.no = err
	g.gone++
}

// there is nil when the store may be asked: of one that is lost, and was not looked at
// yet, all would seem deleted. gone is how many times it was away.
func (g *guarded) there() (gone int, no error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.gone, g.no
}

// seen has it known, unless it was away since gone was the count.
func (g *guarded) seen(gone int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.gone == gone {
		g.no = nil
	}
}

func (g *guarded) Get(key string) ([]byte, bool, error) {
	v, ok, err := g.kv.Get(key)
	return v, ok, g.note(err)
}

func (g *guarded) Delete(key string) error { return g.note(g.kv.Delete(key)) }

func (g *guarded) Keys() ([]string, error) {
	keys, err := g.kv.Keys()
	return keys, g.note(err)
}

func (g *guarded) setAt(key string, value []byte, at time.Time) error {
	if g.timed != nil {
		return g.note(g.timed.SetAt(key, value, at))
	}
	return g.note(g.kv.Set(key, value))
}

// modified is the zero time if it is not known.
func (g *guarded) modified(key string) (time.Time, error) {
	if g.timed == nil {
		return time.Time{}, nil
	}
	at, err := g.timed.Modified(key)
	return at, g.note(err)
}
