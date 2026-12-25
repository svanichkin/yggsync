package folder

import (
	"errors"
	"io/fs"
	"os"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	xattrPrefix = "linux:"
	noAttr      = unix.ENODATA
)

func changedAt(fi fs.FileInfo) time.Time {
	t := fi.Sys().(*syscall.Stat_t).Ctim
	return time.Unix(t.Unix())
}

func syncSoft(h *os.File) error { return h.Sync() }

func clone(r *os.Root, src *os.File, name string) error {
	w, err := r.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return err
	}
	return errors.Join(unix.IoctlFileClone(int(w.Fd()), int(src.Fd())), w.Close())
}

// systemHolds: the other namespaces are the rights and the protection of this
// very system.
func systemHolds(k string) bool { return strings.HasPrefix(k, xattrPrefix+"user.") }

func locked(*os.File) bool { return false }

func readAttrs(h *os.File) (map[string][]byte, error) { return xattrs(h) }

func writeAttr(h *os.File, k string, v []byte) error { return setXattr(h, k, v) }

func removeAttr(h *os.File, k string) error { return removeXattr(h, k) }
