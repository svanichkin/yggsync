//go:build darwin || linux

package folder

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/svanichkin/yggsync/internal/disk"
)

func badName(err error) bool {
	return errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENAMETOOLONG) || errors.Is(err, unix.EILSEQ)
}

func notFolder(err error) bool { return errors.Is(err, unix.ENOTDIR) }

// attrsInStamp: ctime tells of a change of an attribute.
const (
	attrsInStamp = true
	probeAttr    = xattrPrefix + "user.yggsync"
)

func hide(string) {} // its name begins with a dot

func systemID(fi fs.FileInfo) string { return fmt.Sprint(fi.Sys().(*syscall.Stat_t).Ino) }

func systemStamp(fi fs.FileInfo) string {
	return fmt.Sprint(fi.Sys().(*syscall.Stat_t).Ino, "-", changedAt(fi).UnixNano())
}

func space(dir string) (free, total uint64, err error) {
	var s unix.Statfs_t
	if err := unix.Statfs(dir, &s); err != nil {
		return 0, 0, err
	}
	return s.Bavail * uint64(s.Bsize), s.Blocks * uint64(s.Bsize), nil
}

func syncFile(r *os.Root, p string) error {
	h, err := r.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(syncSoft(h), h.Close())
}

func syncNames(r *os.Root, dir string) error {
	h, err := r.Open(dir)
	if err != nil {
		return err
	}
	defer h.Close()
	if err := syncSoft(h); err != nil && !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.ENOTSUP) {
		return err
	}
	return nil
}

// syncAll has the disk itself write down what it was given (syncSoft).
func syncAll(r *os.Root) error {
	h, err := r.Open(idFile)
	if err != nil {
		return err
	}
	defer h.Close()
	return disk.Sync(h)
}

// isPrivate is whether the file, or folder, is its owner's alone.
func isPrivate(h *os.File) bool {
	fi, err := h.Stat()
	return err == nil && fi.Mode()&0o077 == 0
}

func setPrivate(h *os.File) error {
	fi, err := h.Stat()
	if err != nil {
		return err
	}
	return h.Chmod(fi.Mode() &^ 0o077)
}

func xattrs(h *os.File) (map[string][]byte, error) {
	fd := int(h.Fd())
	out := map[string][]byte{}
	var names []byte
	for {
		n, err := unix.Flistxattr(fd, nil)
		if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EPERM) || err == nil && n == 0 {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		names = make([]byte, n)
		n, err = unix.Flistxattr(fd, names)
		if errors.Is(err, unix.ERANGE) {
			continue
		}
		if err != nil {
			return nil, err
		}
		names = names[:n]
		break
	}
	for _, name := range strings.Split(strings.TrimSuffix(string(names), "\x00"), "\x00") {
		k := xattrPrefix + name
		if !systemHolds(k) {
			continue
		}
		for {
			n, err := unix.Fgetxattr(fd, name, nil)
			var v []byte
			if err == nil {
				v = make([]byte, n)
				if n > 0 {
					n, err = unix.Fgetxattr(fd, name, v)
				}
			}
			if errors.Is(err, unix.ERANGE) {
				continue
			}
			if errors.Is(err, unix.ENODATA) || errors.Is(err, noAttr) {
				break // gone since
			}
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			out[k] = v[:n]
			break
		}
	}
	return out, nil
}

func setXattr(h *os.File, k string, v []byte) error {
	return unix.Fsetxattr(int(h.Fd()), strings.TrimPrefix(k, xattrPrefix), v, 0)
}

func removeXattr(h *os.File, k string) error {
	err := unix.Fremovexattr(int(h.Fd()), strings.TrimPrefix(k, xattrPrefix))
	if errors.Is(err, unix.ENODATA) || errors.Is(err, noAttr) {
		return nil
	}
	return err
}
