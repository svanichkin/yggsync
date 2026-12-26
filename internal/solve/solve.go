// Package solve asks a Resolver of what waits for it: package folder's and kv's.
package solve

import (
	"context"
	"errors"
	"io/fs"
	"sync"
	"sync/atomic"
	"time"

	"github.com/svanichkin/yggsync"
)

// First and Last are how long it is from one try to the next. Tests set them.
var First, Last = time.Second, 10 * time.Minute

// Wait is the time to the next try, longer each time.
type Wait struct{ next time.Duration }

// Next is how long to wait now.
func (w *Wait) Next() time.Duration {
	d := max(w.next, First)
	w.next = min(2*d, Last)
	return d
}

// Reset is after a try that did.
func (w *Wait) Reset() { w.next = 0 }

// NoAnswer is an error of the Resolver's own: it is not asked again of the same two (Once).
type NoAnswer struct{ Err error }

func (e NoAnswer) Error() string { return e.Err.Error() }
func (e NoAnswer) Unwrap() error { return e.Err }

// Queue tells Run that there may be something for the Resolver.
type Queue struct {
	wake   chan struct{}
	unseen atomic.Bool // it could not be seen what waits
	mu     sync.Mutex
	none   map[string][2]string // by conflict, the two the Resolver had no answer to
}

func NewQueue() *Queue { return &Queue{wake: make(chan struct{}, 1), none: map[string][2]string{}} }

// Once is ask, of a conflict of these two contents; nil without it, if they are the
// two it gave NoAnswer to the last time.
func (q *Queue) Once(conflict string, of [2]string, ask func() error) error {
	q.mu.Lock()
	was := q.none[conflict]
	q.mu.Unlock()
	if was == of {
		return nil
	}
	err := ask()
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, no := errors.AsType[NoAnswer](err); no {
		q.none[conflict] = of
	} else {
		delete(q.none, conflict)
	}
	return err
}

// Ask has Run look at what waits.
func (q *Queue) Ask() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// Back is after what is shared was seen to be there: what waits is looked at, if it could
// not be before.
func (q *Queue) Back() {
	if q.unseen.Swap(false) {
		q.Ask()
	}
}

// Unseen reports whether it could not be seen what waits.
func (q *Queue) Unseen() bool { return q.unseen.Load() }

// Run has each of the conflicts answered, until ctx ends. What could not be done is tried
// again; not so for NoAnswer, nor for fs.ErrNotExist: what it is about was deleted, and
// the user is to say.
func Run[T any](ctx context.Context, q *Queue, conflicts func() ([]T, error), answer func(context.Context, T) error) {
	var wait Wait
	for {
		all, err := conflicts()
		if err != nil {
			q.unseen.Store(true)
		}
		again := err != nil
		for _, c := range all {
			for range 10 { // one changed all the time is left for later
				if ctx.Err() != nil {
					return
				}
				if err = answer(ctx, c); !errors.Is(err, yggsync.ErrChanged) {
					break
				}
			}
			_, no := errors.AsType[NoAnswer](err)
			again = again || err != nil && !no && !errors.Is(err, fs.ErrNotExist)
		}
		var due <-chan time.Time
		if again {
			due = time.After(wait.Next())
		} else {
			wait.Reset()
		}
		select {
		case <-ctx.Done():
			return
		case <-q.wake:
		case <-due:
		}
	}
}
