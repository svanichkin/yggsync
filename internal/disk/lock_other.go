//go:build !(darwin || linux || freebsd || netbsd || openbsd || dragonfly || windows)

package disk

import (
	"io"
	"os"
)

// Lock takes the file, on a system where that keeps nobody else out: with
// ErrNoLock.
func Lock(path string) (io.Closer, error) {
	f, err := Open(path, os.O_RDWR|os.O_CREATE)
	if err != nil {
		return nil, err
	}
	return f, ErrNoLock
}

var notThere []error
