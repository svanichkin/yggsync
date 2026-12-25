package folder

import (
	"io/fs"
	"os"
	"path"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	xattrPrefix = "mac:"
	noAttr      = unix.ENOATTR
)

func changedAt(fi fs.FileInfo) time.Time {
	t := fi.Sys().(*syscall.Stat_t).Ctimespec
	return time.Unix(t.Sec, t.Nsec)
}

func fileNow() time.Time { return time.Now() }

// syncSoft gives the file to the disk; syncAll has the disk write it down, once
// for many.
func syncSoft(h *os.File) error { return unix.Fsync(int(h.Fd())) }

func clone(r *os.Root, src *os.File, name string) error {
	d, err := r.Open(path.Dir(name))
	if err != nil {
		return err
	}
	defer d.Close()
	return unix.Fclonefileat(int(src.Fd()), int(d.Fd()), path.Base(name), 0)
}

// systemHolds leaves out com.apple.provenance: the system sets it by itself, and
// takes no other value.
func systemHolds(k string) bool {
	return strings.HasPrefix(k, xattrPrefix) && k != "mac:com.apple.provenance" || k == attrHidden || k == attrLocked || k == attrPrivate
}

func flags(h *os.File) (uint32, error) {
	var s unix.Stat_t
	err := unix.Fstat(int(h.Fd()), &s)
	return s.Flags, err
}

func locked(h *os.File) bool {
	n, err := flags(h)
	return err == nil && n&unix.UF_IMMUTABLE != 0
}

func readAttrs(h *os.File) (map[string][]byte, error) {
	out, err := xattrs(h)
	if err != nil {
		return nil, err
	}
	n, err := flags(h)
	if err != nil {
		return nil, err
	}
	if n&unix.UF_HIDDEN != 0 {
		out[attrHidden] = []byte{}
	}
	if n&unix.UF_IMMUTABLE != 0 {
		out[attrLocked] = []byte{}
	}
	if isPrivate(h) {
		out[attrPrivate] = []byte{}
	}
	return out, nil
}

func setFlag(h *os.File, k string, on bool) error {
	n, err := flags(h)
	if err != nil {
		return err
	}
	bit := uint32(unix.UF_HIDDEN)
	if k == attrLocked {
		bit = unix.UF_IMMUTABLE
	}
	if n &^= bit; on {
		n |= bit
	}
	return unix.Fchflags(int(h.Fd()), int(n))
}

func writeAttr(h *os.File, k string, v []byte) error {
	if k == attrPrivate {
		return setPrivate(h)
	}
	if k == attrHidden || k == attrLocked {
		return setFlag(h, k, true)
	}
	return setXattr(h, k, v)
}

func removeAttr(h *os.File, k string) error {
	if k == attrHidden || k == attrLocked {
		return setFlag(h, k, false)
	}
	return removeXattr(h, k)
}
