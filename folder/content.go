package folder

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/svanichkin/yggsync"
)

// A folder's Meta, and an executable file's.
const (
	metaDir  = "dir"
	metaExec = "x"
)

// dirTime is every folder's time of change, later than any file's: of a file
// and a folder of one name the folder stays, on every device.
const dirTime = 1 << 52

// content is the files and folders, as the core sees them.
type content struct{ f *Folder }

func realStamp(fi fs.FileInfo) string {
	return fmt.Sprint(fi.ModTime().UnixNano(), "-", fi.Size(), "-", systemStamp(fi))
}

// stamp is the file's. After changes of our own that are not of its content
// it is as before them. f.mu is held.
func (f *Folder) stamp(key string, fi fs.FileInfo) string {
	s := realStamp(fi)
	if t, ok := f.said[key]; ok {
		if t.real == s {
			return t.said
		}
		delete(f.said, key)
	}
	if f.fresh[key] == s {
		return s + yggsync.Unsettled
	}
	if delete(f.fresh, key); recent(fi) {
		f.fresh[key] = s
		s += yggsync.Unsettled
	}
	return s
}

// settle is of what a Scan sees: changed just now when it was read, and not since
// as far as can be told, it is to be read once more. Until then its stamp is as it
// was: the others may take it meanwhile. f.mu is held.
func (f *Folder) settle(key string, fi fs.FileInfo) {
	if fi.IsDir() || recent(fi) {
		return
	}
	delete(f.fresh, key)
	if strings.HasSuffix(f.said[key].said, yggsync.Unsettled) {
		delete(f.said, key)
	}
}

// item is what is at key by fi. f.mu is held.
func (f *Folder) item(key string, fi fs.FileInfo) yggsync.Item {
	if fi.IsDir() {
		return yggsync.Item{Key: key, Meta: metaDir, Modified: dirTime, Private: f.private(key, fi), Stamp: metaDir}
	}
	it := yggsync.Item{Key: key, Size: fi.Size(), Private: f.private(key, fi), Modified: max(1, fi.ModTime().UnixMilli()), Stamp: f.stamp(key, fi)}
	switch {
	case f.noExec:
		it.Meta = yggsync.SameMeta + metaExec
		if m, ok := f.metas[key]; ok && m.real == realStamp(fi) {
			it.Meta = m.said
		}
	case fi.Mode()&0o111 != 0:
		it.Meta = metaExec
	}
	return it
}

// stat is Stat with f.mu held.
func (f *Folder) stat(r *os.Root, key string) (yggsync.Item, error) {
	fi, err := f.lstat(r, key)
	if err != nil {
		return yggsync.Item{}, err
	}
	if f.skipped(key, fi.IsDir()) || f.isDouble(r, key) {
		return yggsync.Item{}, yggsync.ErrIgnored
	}
	if fi.IsDir() && (hidden(key) || f.passing(r, key)) {
		return yggsync.Item{}, fs.ErrNotExist
	}
	it := f.item(key, fi)
	for i, c := range key { // closed by a folder it is in
		if c == '/' && !it.Private && !hidden(key) {
			if d, err := r.Lstat(f.at(key[:i])); err == nil {
				it.Private = f.private(key[:i], d)
			}
		}
	}
	return it, nil
}

func (c content) Stat(key string) (yggsync.Item, error) {
	if !allowed(key) {
		return yggsync.Item{}, yggsync.ErrRefused
	}
	if c.f.skipped(key, false) {
		return yggsync.Item{}, yggsync.ErrIgnored
	}
	r, err := c.f.open()
	if err != nil {
		return yggsync.Item{}, err
	}
	defer r.Close()
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	return c.f.stat(r, key)
}

func (f *Folder) tree(ctx context.Context) (*tree, error) {
	f.mu.Lock()
	t := f.snap
	f.mu.Unlock()
	if t != nil {
		return t, nil
	}
	return f.look(ctx)
}

// look is all there is now.
func (f *Folder) look(ctx context.Context) (*tree, error) {
	r, err := f.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	t, err := f.walk(ctx, r)
	if err != nil {
		return nil, err
	}
	return t, f.here(r)
}

func (c content) List(ctx context.Context) ([]yggsync.Item, error) {
	t, err := c.f.tree(ctx)
	if err != nil {
		return nil, err
	}
	r, err := c.f.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	for _, k := range append(slices.Collect(maps.Keys(c.f.state.Made)), slices.Collect(maps.Keys(c.f.state.Wait))...) {
		if _, err := c.f.lstat(r, k); errors.Is(err, fs.ErrNotExist) { // deleted here, with all in it
			c.f.settled(k)
		}
	}
	maps.DeleteFunc(c.f.fresh, func(k, _ string) bool { return t.info[k] == nil })
	maps.DeleteFunc(c.f.metas, func(k string, _ twin) bool { return t.info[k] == nil })
	var out []yggsync.Item
	for _, k := range slices.Backward(t.keys) { // what is in a folder before it
		if t.info[k].IsDir() && c.f.passing(r, k) {
			if !c.f.empty(r, k) {
				continue
			}
			// The last file in it was deleted here.
			if !c.f.state.Made[k] {
				_ = c.f.rmdir(r, k)
				continue
			}
			delete(c.f.state.Made, k)
			c.f.dirty = true
		}
		c.f.settle(k, t.info[k])
		out = append(out, c.f.item(k, t.info[k]))
	}
	return out, nil
}

type nothing struct{}

func (nothing) ReadAt([]byte, int64) (int, error) { return 0, io.EOF }
func (nothing) Close() error                      { return nil }

func (c content) Open(key string) (yggsync.Content, error) {
	if !allowed(key) {
		return nil, fs.ErrNotExist
	}
	r, err := c.f.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	fi, err := c.f.lstat(r, key)
	if err != nil {
		return nil, err
	}
	if fi.IsDir() {
		return nothing{}, nil
	}
	return r.Open(c.f.at(key))
}

func (c content) Flush() error { return c.f.flush() }

// room is an error when the disk would be left with too little, were size more
// bytes on it: less than 1 GiB, and than a twentieth of it.
func (f *Folder) room(size int64) error {
	free, total, err := space(f.dir)
	if err != nil {
		return nil // it is not known: the write will tell
	}
	if keep := min(1<<30, total/20); free < uint64(size)+keep {
		return fmt.Errorf("folder: too little room on the disk: %d MB free, %d MB are to be left", free>>20, keep>>20)
	}
	return nil
}

func (c content) Put(it yggsync.Item, from io.Reader, old string) (yggsync.Item, error) {
	f := c.f
	if !allowed(it.Key) {
		return yggsync.Item{}, yggsync.ErrRefused
	}
	if f.skipped(it.Key, it.Meta == metaDir) {
		return yggsync.Item{}, yggsync.ErrIgnored
	}
	r, err := f.open()
	if err != nil {
		return yggsync.Item{}, err
	}
	defer r.Close()
	if it.Meta == metaDir {
		return f.putDir(r, it, old)
	}
	if err := f.room(it.Size); err != nil {
		return yggsync.Item{}, err
	}
	tmp, err := f.write(r, from, it.Size)
	if err != nil {
		return yggsync.Item{}, err
	}
	got, err := f.place(r, tmp, it, old)
	if err != nil {
		_ = r.Remove(tmp)
		return yggsync.Item{}, err
	}
	f.came(it)
	return got, nil
}

// write puts size bytes in a new file of ours.
func (f *Folder) write(r *os.Root, from io.Reader, size int64) (tmp string, err error) {
	if err := r.MkdirAll(tmpDir, 0o700); err != nil {
		return "", err
	}
	tmp = tmpDir + "/put-" + rand.Text()
	w, err := r.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return "", err
	}
	n, err := io.Copy(w, from)
	if err == nil && n != size {
		err = io.ErrUnexpectedEOF
	}
	if err := errors.Join(err, w.Close()); err != nil {
		_ = r.Remove(tmp)
		return "", err
	}
	return tmp, nil
}

// place makes the file tmp the item, over the one with the stamp old.
func (f *Folder) place(r *os.Root, tmp string, it yggsync.Item, old string) (yggsync.Item, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fi, err := f.lstat(r, it.Key)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return yggsync.Item{}, err
	}
	if f.isDouble(r, it.Key) {
		return yggsync.Item{}, yggsync.ErrIgnored
	}
	was := ""
	if err == nil && !(fi.IsDir() && f.passing(r, it.Key)) {
		was = f.item(it.Key, fi).Stamp
	}
	if was != old {
		return yggsync.Item{}, yggsync.ErrChanged
	}
	defer f.tidy(r, path.Dir(it.Key)) // of folders made in vain
	if err := f.mkdirs(r, path.Dir(it.Key)); err != nil {
		return yggsync.Item{}, err
	}
	p := f.at(it.Key)
	if fi != nil && fi.IsDir() {
		if err := f.rmdir(r, it.Key); err != nil {
			return yggsync.Item{}, err
		}
		fi = nil
	}

	// All the new one is to have, before it is there.
	mode := fs.FileMode(0)
	if fi != nil {
		mode = fi.Mode().Perm()
		if src, err := r.Open(p); err == nil {
			copyAttrs(r, src, tmp)
			src.Close()
		}
	} else if t, err := r.Lstat(tmp); err == nil {
		mode = t.Mode().Perm()
	}
	if mode &^= 0o111; it.Meta == metaExec {
		mode |= mode & 0o444 >> 2
	}
	closed := false
	if !f.noExec {
		was := mode
		if it.Private {
			mode &^= 0o077
		}
		closed = mode&0o077 == 0 && (fi == nil || mode != was)
		if err := r.Chmod(tmp, mode); err != nil {
			return yggsync.Item{}, err
		}
	}
	if err := r.Chtimes(tmp, time.Time{}, time.UnixMilli(it.Modified)); err != nil {
		return yggsync.Item{}, err
	}
	if err := syncFile(r, tmp); err != nil {
		return yggsync.Item{}, err
	}

	if closed {
		if err := f.closing(r, it.Key); err != nil {
			return yggsync.Item{}, err
		}
	}
	if fi == nil {
		if _, err := r.Lstat(p); err == nil { // not to the letter
			return yggsync.Item{}, fmt.Errorf("%s: a file whose name differs in case is there, and this disk takes them for one", it.Key)
		}
		// A link is never made over a file that came just now.
		if err := link(r, tmp, p); err == nil {
			err = r.Remove(tmp)
			if err != nil {
				return yggsync.Item{}, err
			}
		} else if errors.Is(err, fs.ErrExist) {
			return yggsync.Item{}, yggsync.ErrChanged
		} else if err := r.Rename(tmp, p); err != nil {
			if badName(err) {
				err = fmt.Errorf("%w: %w", yggsync.ErrRefused, err)
			}
			return yggsync.Item{}, err
		}
	} else {
		if err := f.replace(r, tmp, p, it.Key); err != nil {
			return yggsync.Item{}, err
		}
	}
	f.touch(p)
	if f.anyCase {
		f.exact[it.Key] = true
	}
	delete(f.said, it.Key)
	if closed && !(it.Private && f.copies[it.Key]) {
		f.closed(it.Key)
	}
	delete(f.copies, it.Key)
	f.early(r, it.Key)
	if fi, err = r.Lstat(p); err != nil {
		return yggsync.Item{}, err
	}
	if it.Size > readAgain && fi.ModTime().Nanosecond() != 0 {
		s := realStamp(fi)
		f.said[it.Key] = twin{s, s}
	}
	if delete(f.metas, it.Key); f.noExec && !strings.HasPrefix(it.Meta, yggsync.SameMeta) {
		f.metas[it.Key] = twin{realStamp(fi), it.Meta}
	}
	got := f.item(it.Key, fi)
	if f.noExec {
		got.Meta = it.Meta
	}
	return got, nil
}

// replace has tmp be at p, and the file there with the old ones. At any time
// one or the other is at p.
func (f *Folder) replace(r *os.Root, tmp, p, key string) error {
	unlock(r, p)
	if f.opts.KeepOld < 0 {
		return r.Rename(tmp, p)
	}
	old, err := f.oldPlace(r, key, "replaced")
	if err != nil {
		return err
	}
	if link(r, p, old) == nil {
		return r.Rename(tmp, p)
	}
	// A disk with no links: it is noted what goes where, should we end, or the disk
	// be gone, between the two (finish). The note goes when both are on the disk
	// (flush).
	f.swapMu.Lock()
	defer f.swapMu.Unlock()
	swap := tmpDir + "/swap-" + rand.Text()
	w, err := r.OpenFile(swap, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = w.WriteString(p + "\x00" + old)
	if err := errors.Join(err, syncSoft(w), w.Close()); err != nil {
		_ = r.Remove(swap)
		return err
	}
	if err = rename(r, p, old); err == nil {
		if err = rename(r, tmp, p); err == nil {
			f.swaps[swap] = true
			return nil
		}
		_ = rename(r, old, p)
	}
	if _, gone := r.Lstat(p); gone != nil {
		f.whole.Store(false)
		return err
	}
	_ = r.Remove(swap)
	return err
}

// Tests have these fail.
var link, rename = (*os.Root).Link, (*os.Root).Rename

// unswap puts a file back in its place, if nothing is there. An error: it is not there,
// and is not one deleted.
func unswap(r *os.Root, swap string) error {
	b, err := r.ReadFile(swap)
	if err != nil {
		return err
	}
	if p, old, ok := strings.Cut(string(b), "\x00"); ok { // else it was cut short: nothing was done yet
		_, err := r.Lstat(p)
		if errors.Is(err, fs.ErrNotExist) {
			// With no such folder, or nothing put aside, it was deleted since.
			if err = rename(r, old, p); errors.Is(err, fs.ErrNotExist) {
				err = nil
			}
		}
		if err != nil {
			return fmt.Errorf("%s: it is in %s, and cannot be put back: %w", p, old, err)
		}
	}
	_ = r.Remove(swap)
	return nil
}

func (f *Folder) putDir(r *os.Root, it yggsync.Item, old string) (yggsync.Item, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fi, err := f.lstat(r, it.Key)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return yggsync.Item{}, err
	}
	if f.isDouble(r, it.Key) {
		return yggsync.Item{}, yggsync.ErrIgnored
	}
	was := ""
	if err == nil && !(fi.IsDir() && f.passing(r, it.Key)) {
		was = f.item(it.Key, fi).Stamp
	}
	if was != old {
		return yggsync.Item{}, yggsync.ErrChanged
	}
	if fi != nil && !fi.IsDir() {
		if err := f.retire(r, it.Key); err != nil {
			return yggsync.Item{}, err
		}
	}
	if err := f.mkdirs(r, it.Key); err != nil {
		return yggsync.Item{}, err
	}
	f.settled(it.Key)
	if fi, err := r.Lstat(f.at(it.Key)); err == nil && it.Private && !f.noExec && fi.Mode()&0o077 != 0 {
		if err := f.closing(r, it.Key); err != nil {
			return yggsync.Item{}, err
		}
		if err := r.Chmod(f.at(it.Key), fi.Mode()&^0o077); err != nil {
			return yggsync.Item{}, err
		}
		f.closed(it.Key)
	}
	f.early(r, it.Key)
	return f.item(it.Key, dirInfo{}), nil
}

// readAgain is the size of the longest file that is read once more after it was put
// here, for it may have been changed in that very moment (recent).
const readAgain = 1 << 20

type dirInfo struct{ fs.FileInfo }

func (dirInfo) IsDir() bool       { return true }
func (dirInfo) Mode() fs.FileMode { return fs.ModeDir | 0o755 }

// mkdirs makes the folder key and those it is in. f.mu is held.
func (f *Folder) mkdirs(r *os.Root, key string) error {
	if key == "." {
		return nil
	}
	fi, err := f.lstat(r, key)
	if err == nil && fi.IsDir() {
		return nil
	}
	if err == nil {
		return fmt.Errorf("%s: a file is there, and a folder is to be", key)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := f.mkdirs(r, path.Dir(key)); err != nil {
		return err
	}
	p := f.at(key)
	if f.strict && !strings.HasPrefix(key, service) {
		if err := f.closing(r, key); err != nil {
			return err
		}
	}
	if err := r.Mkdir(p, 0o777); err != nil {
		if badName(err) {
			err = fmt.Errorf("%w: %w", yggsync.ErrRefused, err)
		} else if errors.Is(err, fs.ErrExist) {
			err = fmt.Errorf("%s: a name that differs in case is there, and this disk takes them for one", key)
		}
		return err
	}
	if !strings.HasPrefix(key, service) {
		f.state.Made[key] = true
		f.dirty = true
		if fi, err := r.Lstat(p); err == nil && !f.noExec && fi.Mode()&0o077 == 0 {
			f.closed(key)
		}
	}
	if f.anyCase {
		f.exact[key] = true
	}
	f.touch(p)
	return nil
}

func (c content) Remove(key, old string) error {
	f := c.f
	if !allowed(key) {
		return yggsync.ErrRefused
	}
	r, err := f.open()
	if err != nil {
		return err
	}
	defer r.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	it, err := f.stat(r, key)
	if err != nil {
		return err
	}
	if it.Stamp != old {
		return yggsync.ErrChanged
	}
	if it.Meta != metaDir {
		err = f.retire(r, key)
	} else if f.rmdir(r, key) != nil {
		// Its files are to be deleted yet: it goes with the last one.
		f.state.Wait[key] = time.Now().UnixMilli()
		f.dirty = true
		return nil
	}
	if err != nil {
		return err
	}
	f.tidy(r, path.Dir(key))
	return nil
}

// retire takes the file away, to the old ones. f.mu is held.
func (f *Folder) retire(r *os.Root, key string) error {
	p := f.at(key)
	unlock(r, p)
	if f.opts.KeepOld < 0 {
		if err := r.Remove(p); err != nil {
			return err
		}
	} else {
		old, err := f.oldPlace(r, key, "deleted")
		if err != nil {
			return err
		}
		if err := r.Rename(p, old); err != nil {
			return err
		}
	}
	f.touch(p)
	delete(f.exact, key)
	delete(f.disk, key)
	delete(f.said, key)
	delete(f.metas, key)
	return nil
}

// rmdir takes away a folder that is empty but for the system's own files.
func (f *Folder) rmdir(r *os.Root, key string) error {
	p := f.at(key)
	if !f.empty(r, key) {
		return fmt.Errorf("%s: the folder is not empty", key)
	}
	es := list(r, p)
	for _, e := range es {
		_ = r.Remove(p + "/" + e.Name())
	}
	if err := r.Remove(p); err != nil {
		return err
	}
	f.touch(p)
	delete(f.exact, key)
	delete(f.disk, key)
	f.settled(key)
	return nil
}

// settled is of a folder that is there by itself, or is not at all.
func (f *Folder) settled(key string) {
	_, waits := f.state.Wait[key]
	if waits || f.state.Made[key] {
		delete(f.state.Wait, key)
		delete(f.state.Made, key)
		f.dirty = true
	}
}

// empty is whether nothing is in the folder but the system's own files.
func (f *Folder) empty(r *os.Root, key string) bool {
	es, err := entries(r, f.at(key))
	return err == nil && !slices.ContainsFunc(es, func(e fs.DirEntry) bool { return e.IsDir() || !junk(e.Name()) })
}

// passing is of a folder that is on the disk only for what is in it: to the
// core it is not there.
func (f *Folder) passing(r *os.Root, key string) bool { return f.state.Made[key] || f.waits(r, key) }

// tidy takes away the folders that were there for the last file in them.
func (f *Folder) tidy(r *os.Root, key string) {
	for ; key != "."; key = path.Dir(key) {
		_, waits := f.state.Wait[key]
		if !waits && !f.state.Made[key] && !hidden(key) || f.rmdir(r, key) != nil {
			return
		}
	}
}

// waits is whether the folder was deleted, and is there only for the files to
// be deleted in it. One put into it since calls that off.
func (f *Folder) waits(r *os.Root, key string) bool {
	since, ok := f.state.Wait[key]
	if !ok {
		return false
	}
	var newer func(key string) bool
	newer = func(key string) bool {
		for _, e := range list(r, f.at(key)) {
			k := key + "/" + e.Name()
			if f.skips(k, e.IsDir()) {
				continue
			}
			if e.IsDir() {
				if newer(k) {
					return true
				}
				continue
			}
			if fi, err := r.Lstat(f.at(key) + "/" + e.Name()); err == nil && fi.Mode().IsRegular() && changedAt(fi).UnixMilli() > since {
				return true
			}
		}
		return false
	}
	if !newer(key) {
		return true
	}
	delete(f.state.Wait, key)
	f.dirty = true
	return false
}

// staged is a large file that comes, put together in our folder.
type staged struct {
	*os.File
	f    *Folder
	name string
}

func (s *staged) Remove() error {
	s.File.Close()
	r, err := s.f.open()
	if err != nil {
		return err
	}
	defer r.Close()
	if err := r.Remove(s.name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// Stage is for yggsync.Stager. The file begins as a copy of the one like it, by
// the disk's own means where it can: then what both have is on it once.
func (c content) Stage(it yggsync.Item, id, like string) (yggsync.Staged, error) {
	f := c.f
	if !allowed(it.Key) {
		return nil, yggsync.ErrRefused
	}
	r, err := f.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if err := r.MkdirAll(tmpDir, 0o700); err != nil {
		return nil, err
	}
	name := tmpDir + "/" + short(it.Key) + "-" + id
	if _, err := r.Lstat(name); err != nil {
		f.mu.Lock()
		cloned := false
		if !allowed(like) {
			like = it.Key
		}
		if fi, err := f.lstat(r, like); err == nil && fi.Mode().IsRegular() {
			if src, err := r.Open(f.at(like)); err == nil {
				if cloned = clone(r, src, name) == nil; cloned {
					unlock(r, name)
					_ = r.Chmod(name, 0o600)
				} else {
					_ = r.Remove(name)
				}
				src.Close()
			}
		}
		f.mu.Unlock()
		size := it.Size
		if cloned {
			size = 0
		}
		if err := f.room(size); err != nil {
			_ = r.Remove(name)
			return nil, err
		}
	}
	w, err := r.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o666)
	if err != nil {
		return nil, err
	}
	return &staged{w, f, name}, nil
}

func (c content) PutStaged(it yggsync.Item, s yggsync.Staged, old string) (yggsync.Item, error) {
	st, ok := s.(*staged)
	if !ok {
		return yggsync.Item{}, errors.New("folder: not a file of this folder's")
	}
	r, err := c.f.open()
	if err != nil {
		return yggsync.Item{}, err
	}
	defer r.Close()
	if err := st.File.Close(); err != nil { // Windows renames no file that is open
		return yggsync.Item{}, err
	}
	got, err := c.f.place(r, st.name, it, old)
	if err != nil {
		w, err2 := r.OpenFile(st.name, os.O_RDWR, 0)
		if err2 == nil {
			st.File = w
		}
		return yggsync.Item{}, errors.Join(err, err2)
	}
	c.f.came(it)
	return got, nil
}
