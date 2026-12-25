package folder

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"syscall"
	"time"
)

const (
	attrsInStamp = false
	probeAttr    = attrHidden
)

func badName(err error) bool   { return strings.Contains(err.Error(), "bad character in file name") }
func notFolder(err error) bool { return strings.Contains(err.Error(), "not a directory") }
func hide(string)              {}

// systemStamp is the file's qid: its version is another after any change.
func systemStamp(fi fs.FileInfo) string {
	d, ok := fi.Sys().(*syscall.Dir)
	if !ok {
		return ""
	}
	return fmt.Sprint(d.Qid.Path, "-", d.Qid.Vers)
}

func systemID(fi fs.FileInfo) string {
	d, ok := fi.Sys().(*syscall.Dir)
	if !ok {
		return ""
	}
	return fmt.Sprint(d.Qid.Path)
}

func changedAt(fi fs.FileInfo) time.Time { return fi.ModTime() }

func fileNow() time.Time { return time.Now() }

func space(string) (free, total uint64, err error) { return 0, 0, errors.ErrUnsupported }

func syncSoft(h *os.File) error { return h.Sync() }

func syncFile(r *os.Root, p string) error {
	h, err := r.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(h.Sync(), h.Close())
}

func syncNames(*os.Root, string) error       { return nil }
func syncAll(*os.Root) error                 { return nil }
func clone(*os.Root, *os.File, string) error { return errors.ErrUnsupported }

func systemHolds(string) bool                       { return false }
func locked(*os.File) bool                          { return false }
func readAttrs(*os.File) (map[string][]byte, error) { return map[string][]byte{}, nil }
func writeAttr(*os.File, string, []byte) error      { return errors.ErrUnsupported }
func removeAttr(*os.File, string) error             { return nil }
