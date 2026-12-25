// Package disk writes files so that they are there after the power is gone.
package disk

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
)

// ErrLocked: another program, or another part of this one, has the file.
var ErrLocked = errors.New("in use")

// LockUser is Lock by a name, for the programs of this user on this computer:
// nothing is held open on the disk the name is of. Where there is no place for
// it, it keeps nobody out.
var LockUser = func(name string) (io.Closer, error) {
	dir, err := os.UserCacheDir()
	if err != nil {
		dir = os.TempDir()
	}
	l, err := Lock(filepath.Join(dir, "yggsync", name+".lock"))
	if err == nil || errors.Is(err, ErrLocked) {
		return l, err
	}
	return io.NopCloser(nil), nil
}

// Sync waits for the file to be on the disk (the simulations do without).
var Sync = (*os.File).Sync

// Write replaces the file whole, on the disk when it returns.
func Write(path string, data []byte) error {
	if err := write(path, data, Sync); err != nil {
		return err
	}
	SyncDir(filepath.Dir(path))
	return nil
}

// WriteSoft is Write that does not wait for the disk: with the power gone the
// file may be empty, or in part.
func WriteSoft(path string, data []byte) error {
	return write(path, data, func(*os.File) error { return nil })
}

func write(path string, data []byte, sync func(*os.File) error) error {
	tmp := path + ".new"
	f, err := Open(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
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
