package folder

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/disk"
)

const oldTime = "2006-01-02 15-04-05"

// Old is a version of a file another device's change replaced or deleted here.
type Old struct {
	Path    string    // in the folder
	File    string    // where the version is now
	At      time.Time // when it was put aside
	Deleted bool      // not replaced
}

func parseOld(name string) (at time.Time, deleted, ok bool) {
	name, _, _ = strings.Cut(name, "~")
	if len(name) < len(oldTime)+1 {
		return at, false, false
	}
	at, err := time.ParseInLocation(oldTime, name[:len(oldTime)], time.UTC)
	return at, name[len(oldTime)+1:] == "deleted", err == nil
}

// oldPlace is a new place for a file that is put aside. f.mu is held.
func (f *Folder) oldPlace(r *os.Root, key, why string) (string, error) {
	dir := oldDir + "/" + time.Now().UTC().Format(oldTime) + " " + why
	for i := 1; ; i++ {
		p := dir + "/" + key
		if i > 1 {
			p = fmt.Sprint(dir, "~", i, "/", key)
		}
		if err := r.MkdirAll(path.Dir(p), 0o700); err != nil {
			if i < 100 { // a file is where a folder is to be
				continue
			}
			return "", err
		}
		if _, err := r.Lstat(p); errors.Is(err, fs.ErrNotExist) {
			f.touch(p)
			return p, nil
		} else if err != nil {
			return "", err
		}
	}
}

// Old are the versions kept, the oldest first.
func (f *Folder) Old() ([]Old, error) {
	r, err := f.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var out []Old
	err = fs.WalkDir(r.FS(), oldDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || junk(d.Name()) || f.doubles && strings.HasPrefix(d.Name(), double) {
			return err
		}
		dir, key, _ := strings.Cut(strings.TrimPrefix(p, oldDir+"/"), "/")
		if at, deleted, ok := parseOld(dir); ok && key != "" {
			if k, ok := strings.CutPrefix(key, conflicts+"/"); ok {
				_, key, _ = strings.Cut(k, "/")
			}
			out = append(out, Old{key, filepath.Join(f.dir, filepath.FromSlash(p)), at, deleted})
		}
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		err = nil
	}
	return out, err
}

// Restore puts an old version back in its place, on every device. The one
// there is put aside in its turn. After an error, ctx's end too, nothing is changed but
// that the others may not be told of it before the next Scan.
func (f *Folder) Restore(ctx context.Context, o Old) error {
	ctx, done, err := f.change(ctx)
	if err != nil {
		return err
	}
	defer done()
	p, err := filepath.Rel(f.dir, o.File)
	if err != nil {
		return err
	}
	return f.orClosed(f.bring(ctx, filepath.ToSlash(p), o.Path, time.Now(), nil))
}

var cloned = clone // tests have it fail

// bring puts a copy of the file at from, a path in the folder, in the place of
// key: a change of this device's. stamp, if any, is of the one it is to replace.
func (f *Folder) bring(ctx context.Context, from, key string, at time.Time, stamp *string) error {
	if _, err := f.copyTo(ctx, from, key, at, stamp); err != nil {
		return err
	}
	return f.changed(key)
}

// copyTo is bring, and the core is to be told yet.
func (f *Folder) copyTo(ctx context.Context, from, key string, at time.Time, stamp *string) (it yggsync.Item, err error) {
	r, err := f.open()
	if err != nil {
		return it, err
	}
	defer r.Close()
	src, err := r.Open(from)
	if err != nil {
		return it, err
	}
	defer src.Close()
	fi, err := src.Stat()
	if err != nil {
		return it, err
	}
	if err := r.MkdirAll(tmpDir, 0o700); err != nil {
		return it, err
	}
	tmp := tmpDir + "/put-" + rand.Text()
	if cloned(r, src, tmp) != nil {
		_ = r.Remove(tmp)
		if err := f.room(fi.Size()); err != nil {
			return it, err
		}
		if tmp, err = f.write(r, disk.Until(ctx, src), fi.Size()); err != nil {
			return it, err
		}
	}
	unlock(r, tmp)
	it = yggsync.Item{Key: key, Size: fi.Size(), Modified: at.UnixMilli(), Private: fi.Mode()&0o077 == 0 && !f.noExec}
	switch {
	case f.noExec:
		it.Meta = yggsync.SameMeta + metaExec
		if known, ok := f.node.Item(f.name, from); ok && hidden(from) { // the core knows it
			it.Meta = known.Meta
		}
	case fi.Mode()&0o111 != 0:
		it.Meta = metaExec
	}
	old := ""
	if stamp != nil {
		old = *stamp
	} else if now, err := (content{f}).Stat(key); err == nil {
		old = now.Stamp
	} else if !errors.Is(err, fs.ErrNotExist) {
		return it, err
	}
	if err = ctx.Err(); err == nil {
		var got yggsync.Item
		if got, err = f.place(r, tmp, it, old); err == nil {
			it.Stamp = got.Stamp
		}
	}
	if err != nil {
		_ = r.Remove(tmp)
		return it, err
	}
	if it.Private { // it was so before: for all
		f.mu.Lock()
		if f.state.Held[key][attrPrivate].Not {
			f.drop(key, attrPrivate)
		}
		if f.unsure {
			f.sure[key] = true
		}
		f.mu.Unlock()
	}
	return it, nil
}

// changed tells the core of a change made here, with the folders made for it. The
// change is there: only Close ends it, and then the next Share finds it.
func (f *Folder) changed(keys ...string) error {
	var all []string
	f.mu.Lock()
	for _, k := range keys {
		for d := path.Dir(k); d != "."; d = path.Dir(d) {
			if f.state.Made[d] {
				delete(f.state.Made, d)
				f.dirty = true
				all = append(all, d)
			}
		}
		all = append(all, k)
	}
	f.mu.Unlock()
	err := f.node.Changed(f.ctx, f.name, all...)
	if f.ctx.Err() != nil {
		err = nil
	}
	return errors.Join(f.flush(), err)
}
