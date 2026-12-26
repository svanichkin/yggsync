// Package disk writes files so that they are there after the power is gone.
package disk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
)

// Until is r, to be read until ctx ends: it may be long.
func Until(ctx context.Context, r io.Reader) io.Reader { return until{r, ctx} }

type until struct {
	io.Reader
	ctx context.Context
}

func (r until) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(b)
}

// ErrLocked: another program, or another part of this one, has the file.
var ErrLocked = errors.New("in use")

// ErrNoLock: there are no locks here. What is given with it keeps nobody out,
// and is to be closed all the same.
var ErrNoLock = errors.New("no locks")

// LockUser is Lock by a name, for the programs of this user on this computer:
// nothing is held open on the disk the name is of. Where there is no place for
// it (ErrNoLock), it keeps nobody out.
var LockUser = func(name string) (io.Closer, error) {
	dir, err := os.UserCacheDir()
	if err != nil {
		dir = os.TempDir()
	}
	l, err := Lock(filepath.Join(dir, "yggsync", name+".lock"))
	if l == nil && noPlace(err) {
		return io.NopCloser(nil), fmt.Errorf("%w: %w", ErrNoLock, err)
	}
	return l, err
}

// noPlace is of a system that lets the program keep no files where they
// belong, not of one that is out of something for now.
func noPlace(err error) bool {
	for _, e := range append([]error{fs.ErrPermission, fs.ErrNotExist}, notThere...) {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// Sync waits for the file to be on the disk (the simulations do without).
var Sync = (*os.File).Sync

// Write replaces the file whole, on the disk when it returns.
func Write(path string, data []byte) error {
	return WriteFrom(path, bytes.NewReader(data), func() {})
}

// WriteFrom is Write of all there is to read; read is called when that was done,
// before the file is replaced: it may be the one read from.
func WriteFrom(path string, from io.Reader, read func()) error {
	if err := write(path, from, Sync, read); err != nil {
		return err
	}
	SyncDir(filepath.Dir(path))
	return nil
}

// WriteSoft is Write that does not wait for the disk: with the power gone the
// file may be empty, or in part.
func WriteSoft(path string, data []byte) error {
	return write(path, bytes.NewReader(data), func(*os.File) error { return nil }, func() {})
}

func write(path string, from io.Reader, sync func(*os.File) error, read func()) error {
	tmp := path + ".new"
	f, err := Open(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, from)
	read()
	if err := errors.Join(err, sync(f), f.Close()); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

// Open opens a file of the user's alone, and makes its folder anew if it was
// deleted.
func Open(path string, how int) (*os.File, error) {
	f, err := os.OpenFile(path, how, 0o600)
	if errors.Is(err, fs.ErrNotExist) && how&os.O_CREATE != 0 {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return nil, err
		}
		return os.OpenFile(path, how, 0o600)
	}
	return f, err
}

// SyncDir has the names in a folder on the disk too, where the system can
// (Windows sees to it itself).
func SyncDir(dir string) {
	if runtime.GOOS == "windows" || runtime.GOOS == "plan9" {
		return
	}
	if d, err := os.Open(dir); err == nil {
		_ = Sync(d)
		d.Close()
	}
}
