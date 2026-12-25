//go:build !(darwin || linux || freebsd || netbsd || openbsd || dragonfly || windows)

package disk

import (
	"io"
	"os"
)

// Lock takes the file, on a system where that keeps nobody else out.
func Lock(path string) (io.Closer, error) { return Open(path, os.O_RDWR|os.O_CREATE) }
