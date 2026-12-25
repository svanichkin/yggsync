//go:build darwin || linux || freebsd || netbsd || openbsd || dragonfly

package disk

import (
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
)

// Lock takes the file for this caller alone, until it is closed or the program
// ends in any way. ErrLocked: another has it. ErrNoLock: see there.
func Lock(path string) (io.Closer, error) {
	f, err := Open(path, os.O_RDWR|os.O_CREATE)
	if err != nil {
		return nil, err
	}
	for {
		err = flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err != syscall.EINTR {
			break
		}
	}
	switch err {
	case nil:
		return locked{f}, nil
	case syscall.EWOULDBLOCK:
		f.Close()
		return nil, ErrLocked
	}
	if errors.Is(err, errors.ErrUnsupported) || errors.Is(err, syscall.ENOLCK) { // of the disk
		return f, fmt.Errorf("%w: %w", ErrNoLock, err)
	}
	f.Close()
	return nil, &os.PathError{Op: "lock", Path: path, Err: err}
}

var flock = syscall.Flock // tests have it fail

type locked struct{ *os.File }

// Close lets go at once: a program started at this moment may have the file
// open for a while yet.
func (l locked) Close() error {
	_ = syscall.Flock(int(l.Fd()), syscall.LOCK_UN)
	return l.File.Close()
}

var notThere = []error{syscall.ENOTDIR, syscall.EROFS} // noPlace
