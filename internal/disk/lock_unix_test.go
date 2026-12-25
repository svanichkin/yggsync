//go:build darwin || linux || freebsd || netbsd || openbsd || dragonfly

package disk

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"
)

// A disk with no locks is told from one that fails.
func TestLockFails(t *testing.T) {
	was, user := flock, LockUser
	defer func() { flock = was }()
	p := filepath.Join(t.TempDir(), "lock")
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	for _, no := range []error{syscall.ENOTSUP, syscall.EOPNOTSUPP, syscall.ENOSYS, syscall.ENOLCK} {
		flock = func(int, int) error { return no }
		for _, lock := range []func() (interface{ Close() error }, error){
			func() (interface{ Close() error }, error) { return Lock(p) },
			func() (interface{ Close() error }, error) { return user("x") },
		} {
			l, err := lock()
			if !errors.Is(err, ErrNoLock) || !errors.Is(err, no) || l == nil {
				t.Fatal(no, err)
			}
			l.Close()
		}
	}
	for _, bad := range []error{syscall.EIO, syscall.EBADF, syscall.EMFILE} {
		flock = func(int, int) error { return bad }
		if l, err := Lock(p); !errors.Is(err, bad) || errors.Is(err, ErrNoLock) || errors.Is(err, ErrLocked) || l != nil {
			t.Fatal(bad, err)
		}
		if l, err := user("x"); !errors.Is(err, bad) || errors.Is(err, ErrNoLock) || l != nil {
			t.Fatal(bad, err)
		}
	}
	tries := 0
	flock = func(fd, how int) error {
		if tries++; tries == 1 {
			return syscall.EINTR
		}
		return was(fd, how)
	}
	l, err := Lock(p)
	if err != nil || tries != 2 {
		t.Fatal(err, tries)
	}
	l.Close()
}
