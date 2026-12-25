package folder

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/svanichkin/yggsync"
)

// Conflict is what becomes of the earlier of two versions of a file changed on
// two devices apart.
type Conflict int

const (
	// Newest: it goes to the old ones (Old), on the device it was made on.
	Newest Conflict = iota
	// Ask: it waits, out of sight, on every device, until one of them decides
	// (Conflicts, Resolve).
	Ask
	// KeepBoth: it is put beside, as "name (conflict 2026-12-25 14-30-05).ext".
	KeepBoth
)

func (f *Folder) beside(key string, at int64) string {
	dir, name := path.Split(key)
	ext := path.Ext(name)
	if ext == name { // ".profile"
		ext = ""
	}
	return dir + strings.TrimSuffix(name, ext) + " (" + f.word + " " + time.UnixMilli(at).UTC().Format(oldTime) + ")" + ext
}

// copy is yggsync.Options.Copy.
func (f *Folder) copy(earlier, later yggsync.Item) string {
	key := f.copyKey(earlier, later)
	if key != "" && earlier.Private {
		f.mu.Lock()
		f.copies[key] = true
		f.mu.Unlock()
	}
	return key
}

func (f *Folder) copyKey(earlier, later yggsync.Item) string {
	switch {
	case earlier.Meta == metaDir || hidden(earlier.Key):
		return ""
	case later.Meta == metaDir: // the two cannot be at one name
		return f.beside(earlier.Key, earlier.Modified)
	}
	rule := f.opts.Conflict
	if f.opts.Rule != nil {
		rule = f.opts.Rule(earlier.Key)
	}
	switch rule {
	case Ask:
		if later.Modified == earlier.Modified || later.Modified == earlier.Modified+1 {
			// Of one and the same time are two answers of Resolvers to one conflict; a
			// millisecond after the version in place is the answer given to it, when it
			// came here before that version was settled.
			return ""
		}
		return fmt.Sprint(conflicts, "/", earlier.Modified, "-", later.Modified, "/", earlier.Key)
	case KeepBoth:
		return f.beside(earlier.Key, earlier.Modified)
	}
	return ""
}

// Unresolved is a version of a file that waits.
type Unresolved struct {
	Path    string    // the file, in the folder: the later version is there
	Earlier string    // where the version that waits is; not to be written to
	At      time.Time // when that was changed

	key   string
	later int64
}

// Conflicts are the versions that wait, the oldest first; the same ones on
// every device. Resolve decides on one.
func (f *Folder) Conflicts() ([]Unresolved, error) {
	r, err := f.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var out []Unresolved
	err = fs.WalkDir(r.FS(), conflicts, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || junk(d.Name()) || f.doubles && strings.HasPrefix(d.Name(), double) {
			return err
		}
		times, key, ok := strings.Cut(strings.TrimPrefix(p, conflicts+"/"), "/")
		a, b, ok2 := strings.Cut(times, "-")
		earlier, err1 := strconv.ParseInt(a, 10, 64)
		later, err2 := strconv.ParseInt(b, 10, 64)
		if ok && ok2 && err1 == nil && err2 == nil {
			out = append(out, Unresolved{key, filepath.Join(f.dir, filepath.FromSlash(p)), time.UnixMilli(earlier), p, later})
		}
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		err = nil
	}
	slices.SortFunc(out, func(a, b Unresolved) int { return strings.Compare(a.key, b.key) })
	return out, err
}

// Answer is what to do with a version that waits.
type Answer int

const (
	Later   Answer = iota // leave the one in place
	Earlier               // put the one that waits in its place
	Both                  // leave it, and put the other beside, as KeepBoth
)

// Resolve ends a conflict on every device. Of one resolved already, here or on
// another device, it is fs.ErrNotExist.
func (f *Folder) Resolve(ctx context.Context, c Unresolved, a Answer) error {
	done, err := f.change(ctx)
	if err != nil {
		return err
	}
	defer done()
	return f.resolve(ctx, c, a, time.Now(), nil)
}

func (f *Folder) resolve(ctx context.Context, c Unresolved, a Answer, at time.Time, stamp *string) error {
	if _, err := (content{f}).Stat(c.key); err != nil {
		return err
	}
	var err error
	switch a {
	case Earlier:
		err = f.bring(ctx, c.key, c.Path, at, stamp)
	case Both:
		err = f.bring(ctx, c.key, f.beside(c.Path, c.At.UnixMilli()), c.At, nil)
	}
	if err != nil {
		return err
	}
	return f.dismiss(ctx, c)
}

// dismiss takes the version that waited away.
func (f *Folder) dismiss(ctx context.Context, c Unresolved) error {
	r, err := f.open()
	if err != nil {
		return err
	}
	defer r.Close()
	f.mu.Lock()
	err = f.retire(r, c.key)
	f.tidy(r, path.Dir(c.key))
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.changed(ctx, c.key)
}

// came is after an item was taken from another device.
func (f *Folder) came(it yggsync.Item) {
	if f.opts.Resolver == nil {
		return
	}
	f.mu.Lock()
	f.taken[it.Key] = it.Modified
	f.mu.Unlock()
	if hidden(it.Key) || f.isAwaited(it.Key) {
		select {
		case f.unsolved <- struct{}{}:
		default:
		}
	}
}

func (f *Folder) isAwaited(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	was := f.awaited[key]
	delete(f.awaited, key)
	return was
}

// solve has the Resolver answer what waits.
func (f *Folder) solve(ctx context.Context) {
	for {
		all, _ := f.Conflicts() // an error of the folder's: the next time
		for _, c := range all {
			for range 10 { // a file changed all the time is left for later
				if err := f.answer(ctx, c); ctx.Err() != nil || !errors.Is(err, yggsync.ErrChanged) {
					break
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-f.unsolved:
		}
	}
}

func (f *Folder) answer(ctx context.Context, c Unresolved) error {
	f.mu.Lock()
	f.awaited[c.Path] = true
	f.mu.Unlock()
	known, ok := f.node.Item(f.name, c.Path)
	if !ok || known.Modified < c.later {
		return nil // the later version is on its way: Put tells
	}
	f.isAwaited(c.Path)
	f.mu.Lock()
	answered := known.Modified == c.later+1 && f.taken[c.Path] == known.Modified
	f.mu.Unlock()
	if answered { // by another device's Resolver
		return f.dismiss(ctx, c)
	}
	now := filepath.Join(f.dir, filepath.FromSlash(c.Path))
	it, err := (content{f}).Stat(c.Path)
	if err != nil {
		return err // deleted since: the user is to say
	}
	if it.Stamp != known.Stamp {
		_ = f.node.Changed(ctx, f.name, c.Path)
		return yggsync.ErrChanged
	}
	result, err := f.opts.Resolver(ctx, now, c.Earlier)
	if err != nil {
		return err
	}
	at := time.UnixMilli(c.later + 1) // the same of every answer to this conflict
	switch filepath.Clean(result) {
	case now:
		return f.resolve(ctx, c, Later, at, nil)
	case c.Earlier:
		return f.resolve(ctx, c, Earlier, at, &it.Stamp)
	}
	if err := f.take(ctx, result, c, at, it); err != nil {
		return err
	}
	return f.dismiss(ctx, c)
}

// take makes the file result, from anywhere, the one at c.Path.
func (f *Folder) take(ctx context.Context, result string, c Unresolved, at time.Time, was yggsync.Item) error {
	src, err := os.Open(result)
	if err != nil {
		return err
	}
	defer src.Close()
	fi, err := src.Stat()
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("folder: the Resolver's %s is not a file", result)
	}
	r, err := f.open()
	if err != nil {
		return err
	}
	defer r.Close()
	if err := f.room(fi.Size()); err != nil {
		return err
	}
	tmp, err := f.write(r, src, fi.Size())
	if err != nil {
		return err
	}
	it := yggsync.Item{Key: c.Path, Size: fi.Size(), Modified: at.UnixMilli(), Meta: was.Meta}
	if _, err := f.place(r, tmp, it, was.Stamp); err != nil {
		_ = r.Remove(tmp)
		return err
	}
	src.Close()
	_ = os.Remove(result)
	return f.changed(ctx, c.Path)
}
