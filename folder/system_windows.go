package folder

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	winPrefix    = "win:"
	attrsInStamp = false
	probeAttr    = attrHidden
)

func badName(err error) bool {
	return errors.Is(err, windows.ERROR_INVALID_NAME) || errors.Is(err, windows.ERROR_FILENAME_EXCED_RANGE)
}

func notFolder(err error) bool { return errors.Is(err, windows.ERROR_DIRECTORY) }

func setAttributes(p string, set, clear uint32) error {
	name, err := windows.UTF16PtrFromString(p)
	if err != nil {
		return err
	}
	a, err := windows.GetFileAttributes(name)
	if err != nil {
		return err
	}
	return windows.SetFileAttributes(name, a&^clear|set)
}

func hide(p string) { _ = setAttributes(p, windows.FILE_ATTRIBUTE_HIDDEN, 0) }

func systemStamp(fi fs.FileInfo) string {
	d, ok := fi.Sys().(*syscall.Win32FileAttributeData)
	if !ok {
		return ""
	}
	return time.Unix(0, d.CreationTime.Nanoseconds()).UTC().Format("20060102150405.000000000")
}

func systemID(fi fs.FileInfo) string { return systemStamp(fi) }

func changedAt(fi fs.FileInfo) time.Time { return fi.ModTime() }

func fileNow() time.Time { return time.Now() }

func space(dir string) (free, total uint64, err error) {
	name, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, 0, err
	}
	err = windows.GetDiskFreeSpaceEx(name, &free, &total, nil)
	return free, total, err
}

func syncSoft(h *os.File) error { return h.Sync() }

func syncFile(r *os.Root, p string) error {
	h, err := r.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(h.Sync(), h.Close())
}

func syncNames(*os.Root, string) error { return nil } // the system sees to it
func syncAll(*os.Root) error           { return nil }

func clone(*os.Root, *os.File, string) error { return errors.ErrUnsupported }

func systemHolds(k string) bool {
	return strings.HasPrefix(k, winPrefix) || k == attrHidden || k == attrLocked
}

var (
	kernel32        = windows.NewLazySystemDLL("kernel32.dll")
	findFirstStream = kernel32.NewProc("FindFirstStreamW")
	findNextStream  = kernel32.NewProc("FindNextStreamW")
)

type streamData struct {
	size int64
	name [windows.MAX_PATH + 36]uint16
}

// streams are the names of the file's streams but its content.
func streams(p string) ([]string, error) {
	name, err := windows.UTF16PtrFromString(p)
	if err != nil {
		return nil, err
	}
	var d streamData
	h, _, err := findFirstStream.Call(uintptr(unsafe.Pointer(name)), 0, uintptr(unsafe.Pointer(&d)), 0)
	if windows.Handle(h) == windows.InvalidHandle {
		if errors.Is(err, windows.ERROR_HANDLE_EOF) || errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
			return nil, nil // none, or a disk that has no streams
		}
		return nil, err
	}
	defer windows.FindClose(windows.Handle(h))
	var out []string
	for {
		s := strings.TrimSuffix(strings.TrimPrefix(windows.UTF16ToString(d.name[:]), ":"), ":$DATA")
		if s != "" && !strings.Contains(s, ":") {
			out = append(out, s)
		}
		if ok, _, err := findNextStream.Call(h, uintptr(unsafe.Pointer(&d))); ok == 0 {
			if errors.Is(err, windows.ERROR_HANDLE_EOF) {
				return out, nil
			}
			return nil, err
		}
	}
}

func attributes(h *os.File) uint32 {
	name, err := windows.UTF16PtrFromString(h.Name())
	if err != nil {
		return 0
	}
	a, err := windows.GetFileAttributes(name)
	if err != nil {
		return 0
	}
	return a
}

func locked(h *os.File) bool { return attributes(h)&windows.FILE_ATTRIBUTE_READONLY != 0 }

func readAttrs(h *os.File) (map[string][]byte, error) {
	out := map[string][]byte{}
	names, err := streams(h.Name())
	if err != nil {
		return nil, err
	}
	for _, s := range names {
		f, err := os.Open(h.Name() + ":" + s)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		b, err := io.ReadAll(io.LimitReader(f, maxAttrs+1))
		f.Close()
		if err != nil {
			return nil, err
		}
		out[winPrefix+s] = b
	}
	a := attributes(h)
	if a&windows.FILE_ATTRIBUTE_HIDDEN != 0 {
		out[attrHidden] = []byte{}
	}
	if a&windows.FILE_ATTRIBUTE_READONLY != 0 && a&windows.FILE_ATTRIBUTE_DIRECTORY == 0 {
		out[attrLocked] = []byte{}
	}
	return out, nil
}

func writeAttr(h *os.File, k string, v []byte) error {
	switch k {
	case attrHidden:
		return setAttributes(h.Name(), windows.FILE_ATTRIBUTE_HIDDEN, 0)
	case attrLocked:
		return setAttributes(h.Name(), windows.FILE_ATTRIBUTE_READONLY, 0)
	}
	s := strings.TrimPrefix(k, winPrefix)
	if s == "" || strings.ContainsAny(s, `:/\`) || strings.ContainsRune(s, 0) {
		return errors.ErrUnsupported
	}
	return os.WriteFile(h.Name()+":"+s, v, 0o666)
}

func removeAttr(h *os.File, k string) error {
	switch k {
	case attrHidden:
		return setAttributes(h.Name(), 0, windows.FILE_ATTRIBUTE_HIDDEN)
	case attrLocked:
		return setAttributes(h.Name(), 0, windows.FILE_ATTRIBUTE_READONLY)
	}
	err := os.Remove(h.Name() + ":" + strings.TrimPrefix(k, winPrefix))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}
