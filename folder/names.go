package folder

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"runtime"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"

	"github.com/svanichkin/yggsync"
)

// Keys are paths from the folder, with "/", in Unicode's form NFC.

// double is what macOS puts before a file's name for the file it keeps the
// attributes of that one in, on a disk that has no place for them (FAT, exFAT).
const double = "._"

// junk is of the system's own, and never synced.
func junk(name string) bool {
	name = strings.TrimPrefix(name, double)
	return name == ".DS_Store" || strings.EqualFold(name, "Thumbs.db") || strings.EqualFold(name, "desktop.ini") || name == service
}

// isDouble is whether the key's file holds the attributes of the one beside it,
// that are synced as such, and macOS writes it by itself. Anywhere else, and
// with no such file beside it, "._x" is a file as any. f.mu is held.
func (f *Folder) isDouble(r *os.Root, key string) bool {
	of, ok := strings.CutPrefix(path.Base(key), double)
	if !f.doubles || !ok || of == "" {
		return false
	}
	_, err := r.Lstat(f.at(path.Join(path.Dir(key), of)))
	return err == nil
}

// hidden is of a key in our own folder: a version that waits to be resolved.
func hidden(key string) bool { return strings.HasPrefix(key, conflicts+"/") }

// allowed is whether a key, that may be another device's, can be a path here.
func allowed(key string) bool {
	if key == "" || !utf8.ValidString(key) || !norm.NFC.IsNormalString(key) || strings.HasPrefix(key, "/") {
		return false
	}
	parts := strings.Split(key, "/")
	for i, p := range parts {
		if p == "" || p == "." || p == ".." || len(p) > 255 || strings.ContainsRune(p, 0) || !systemAllows(p) {
			return false
		}
		if strings.EqualFold(p, service) && (i > 0 || !hidden(key) || len(parts) < 4) {
			return false
		}
	}
	return true
}

func windowsAllows(name string) bool {
	if strings.ContainsAny(name, `<>:"\|?*`) || strings.HasSuffix(name, ".") || strings.HasSuffix(name, " ") {
		return false
	}
	for _, r := range name {
		if r < 32 {
			return false
		}
	}
	base, _, _ := strings.Cut(strings.ToUpper(name), ".")
	base = strings.TrimRight(base, " ")
	switch base {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
		return false
	}
	if b, ok := strings.CutPrefix(base, "COM"); ok || strings.HasPrefix(base, "LPT") {
		if !ok {
			b = base[3:]
		}
		if len([]rune(b)) == 1 && strings.Contains("0123456789¹²³", b) {
			return false
		}
	}
	return true
}

func systemAllows(name string) bool { return runtime.GOOS != "windows" || windowsAllows(name) }

// skipped is whether the key is left out, by itself or with a folder it is in.
func (f *Folder) skipped(key string, dir bool) bool {
	if hidden(key) {
		return false
	}
	for i, c := range key {
		if c == '/' && f.skips(key[:i], true) {
			return true
		}
	}
	return f.skips(key, dir)
}

func (f *Folder) skips(key string, dir bool) bool {
	return junk(path.Base(key)) || f.opts.Skip != nil && f.opts.Skip(key, dir)
}

// probe learns what the disk can. f.mu is held.
func (f *Folder) probe(r *os.Root) {
	if f.probed {
		return
	}
	name := tmpDir + "/put-probe"
	if r.MkdirAll(tmpDir, 0o700) != nil {
		return
	}
	w, err := r.OpenFile(name, os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return
	}
	w.Close()
	defer r.Remove(name)
	_, err = r.Lstat(tmpDir + "/PUT-PROBE")
	f.anyCase = err == nil
	mode := func(m fs.FileMode) bool {
		if r.Chmod(name, m) != nil {
			return false
		}
		fi, err := r.Lstat(name)
		return err == nil && fi.Mode().Perm() == m
	}
	f.noExec = !mode(0o700) || !mode(0o600)
	if h, err := r.Open(name); err == nil {
		if writeAttr(h, probeAttr, []byte("x")) == nil {
			_, err = r.Lstat(tmpDir + "/._put-probe")
			f.doubles = err == nil
			f.attrsShow = attrsInStamp && !f.doubles
		}
		h.Close()
	}
	// Closed by this user's umask, or by the user? Of files that were here before it
	// was noted (state.Private) it is not known: they stay as they are elsewhere.
	name = tmpDir + "/put-umask"
	if w, err = r.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o666); err != nil {
		return
	}
	fi, err := w.Stat()
	w.Close()
	_ = r.Remove(name)
	if err != nil {
		return
	}
	f.strict = fi.Mode()&0o077 == 0
	f.unsure = f.strict && !f.state.Private
	f.probed = true
}

// at is where the key is on the disk: a name there may be in another form of
// Unicode. f.mu is held.
func (f *Folder) at(key string) string {
	if len(f.disk) == 0 {
		return key
	}
	if p, ok := f.disk[key]; ok {
		return p
	}
	if i := strings.LastIndexByte(key, '/'); i > 0 {
		return f.at(key[:i]) + key[i:]
	}
	return key
}

// isExact is whether the name on the disk is the key's to the letter, on a
// disk to which "A" and "a" are one. An error: that is not known. f.mu is held.
func (f *Folder) isExact(r *os.Root, key string) (bool, error) {
	if !f.anyCase || f.exact[key] {
		return true, nil
	}
	dir := path.Dir(key)
	es, err := entries(r, f.at(dir))
	for _, e := range es {
		if norm.NFC.String(e.Name()) == path.Base(key) {
			if dir != "." {
				if ok, err := f.isExact(r, dir); !ok {
					return false, err
				}
			}
			f.exact[key] = true
			return true, nil
		}
	}
	return false, err
}

// lstat is what is at the key: fs.ErrNotExist only when the folder is there and
// the item is not. f.mu is held.
func (f *Folder) lstat(r *os.Root, key string) (fs.FileInfo, error) {
	f.probe(r)
	for i, c := range key {
		if c != '/' {
			continue
		}
		fi, err := r.Lstat(f.at(key[:i]))
		if err != nil {
			return nil, f.lost(r, key, err)
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			return nil, yggsync.ErrIgnored // what is behind a link is not of the folder
		}
		if !fi.IsDir() {
			return nil, fs.ErrNotExist
		}
	}
	fi, err := r.Lstat(f.at(key))
	if err != nil {
		return nil, f.lost(r, key, err)
	}
	if ok, err := f.isExact(r, key); err != nil {
		return nil, f.lost(r, key, err)
	} else if !ok {
		return nil, fs.ErrNotExist
	}
	if !fi.IsDir() && !fi.Mode().IsRegular() {
		return nil, yggsync.ErrIgnored
	}
	return fi, nil
}

var errNotWalked = errors.New("folder: not looked through yet: the file may be there under a name in another form of Unicode")

// lost tells an item that is not there from a folder that is not.
func (f *Folder) lost(r *os.Root, key string, err error) error {
	if away := f.here(r); away != nil {
		return away
	}
	if errors.Is(err, fs.ErrNotExist) || notFolder(err) {
		if !f.walked && !norm.NFD.IsNormalString(key) {
			return errNotWalked
		}
		return fs.ErrNotExist
	}
	return err
}

// tree is what is in the folder.
type tree struct {
	keys     []string
	info     map[string]fs.FileInfo
	problems []problem
}

// problem is of what is on the disk and cannot be synced.
type problem struct {
	key string
	err error
}

func (f *Folder) walk(ctx context.Context, r *os.Root) (*tree, error) {
	t := &tree{info: map[string]fs.FileInfo{}}
	disk, exact := map[string]string{}, map[string]bool{}
	f.mu.Lock()
	f.probe(r)
	anyCase, doubles := f.anyCase, f.doubles
	f.mu.Unlock()
	var walk func(r *os.Root, at, key string) error
	walk = func(r *os.Root, at, key string) error {
		d, err := r.Open(".")
		if err != nil {
			return err
		}
		es, err := readDir(d)
		d.Close()
		if err != nil {
			return err
		}
		slices.SortFunc(es, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
		names := map[string]bool{}
		for _, e := range es {
			if doubles {
				names[double+e.Name()] = true
			}
		}
		for _, e := range es {
			if err := ctx.Err(); err != nil {
				return err
			}
			p, k := path.Join(at, e.Name()), path.Join(key, norm.NFC.String(e.Name()))
			ours := k == service || k == conflicts || hidden(k)
			if junk(e.Name()) && k != service || names[e.Name()] || strings.HasPrefix(k, service+"/") && !ours || !ours && f.skips(k, e.IsDir()) {
				continue
			}
			if !e.IsDir() && !e.Type().IsRegular() && e.Type() != fs.ModeIrregular {
				continue
			}
			if !ours && !allowed(k) {
				t.problems = append(t.problems, problem{k, fmt.Errorf("%q: %w: not a name for every device", p, yggsync.ErrRefused)})
				continue
			}
			if _, twice := t.info[k]; twice {
				t.problems = append(t.problems, problem{k, fmt.Errorf("%q: another file of the same name is there, in another form of Unicode", p)})
				continue
			}
			fi, err := r.Lstat(e.Name())
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				t.problems = append(t.problems, problem{k, err})
				continue
			}
			if k != p {
				disk[k] = p
			}
			if anyCase {
				exact[k] = true
			}
			if !ours || !fi.IsDir() && hidden(k) {
				t.keys = append(t.keys, k)
				t.info[k] = fi
			}
			if !fi.IsDir() {
				continue
			}
			sub, err := r.OpenRoot(e.Name())
			if err == nil {
				err = walk(sub, p, k)
				sub.Close()
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				// What is known to be in it the core looks at one by one, and
				// gets this error: nothing is taken for deleted.
				t.problems = append(t.problems, problem{k, fmt.Errorf("%s: %w", p, err)})
			}
		}
		return nil
	}
	if err := walk(r, "", ""); err != nil {
		return nil, f.lost(r, "", err)
	}
	f.mu.Lock()
	f.disk, f.exact, f.walked = disk, exact, true
	f.mu.Unlock()
	return t, nil
}

// timeStep is longer than any system's: the times of files go by 4 ms on Linux
// (10 at the most), by 16 on Windows.
const timeStep = 20 * time.Millisecond

// recent is of a file changed just now: within one step of the system's time, or
// of the disk's (some keep whole seconds), it may change again with no trace.
func recent(fi fs.FileInfo) bool {
	at := fi.ModTime()
	if c := changedAt(fi); c.After(at) {
		at = c
	}
	step := timeStep
	if fi.ModTime().Nanosecond() == 0 {
		step = 2 * time.Second
	}
	return fileNow().Sub(at).Abs() < step
}
