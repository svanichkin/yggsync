package yggsync

import (
	"context"
	"errors"
	"io"
	"sync"
)

// uses counts what goes on with a collection's source: when Unshare and Close
// return, nothing calls it any more.
type uses struct {
	ctx  context.Context // ends with the sharing
	end  context.CancelFunc
	mu   sync.Mutex
	n    int
	idle chan struct{} // closed when the last of them is done, after the end
}

func newUses() *uses {
	u := &uses{idle: make(chan struct{})}
	u.ctx, u.end = context.WithCancel(context.Background())
	return u
}

// enter begins one more use of the source; done is to be called at its end.
// errClosed: the collection is shared no more. The context ends with the
// sharing too. It never waits.
func (u *uses) enter(ctx context.Context) (in context.Context, done func(), err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.ctx.Err() != nil {
		return nil, nil, errClosed
	}
	u.n++
	in, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(u.ctx, cancel)
	return in, func() {
		stop()
		cancel()
		u.mu.Lock()
		defer u.mu.Unlock()
		if u.n--; u.n == 0 && u.ctx.Err() != nil {
			close(u.idle)
		}
	}, nil
}

// stop lets nothing more begin, and has what goes on end soon.
func (u *uses) stop() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.ctx.Err() != nil {
		return
	}
	u.end()
	if u.n == 0 {
		close(u.idle)
	}
}

// until is r, to be read until ctx ends: it may be long.
func until(ctx context.Context, r io.Reader) io.Reader { return untilEnd{r, ctx} }

type untilEnd struct {
	io.Reader
	ctx context.Context
}

func (r untilEnd) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(b)
}

func (u *uses) ended() bool { return u.ctx.Err() != nil }

// orClosed is err, or errClosed if it came of the end of the sharing.
func (u *uses) orClosed(err error) error {
	if errors.Is(err, context.Canceled) && u.ended() {
		return errClosed
	}
	return err
}
