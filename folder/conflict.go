package folder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/disk"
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

func (f *Folder) beside(key string, at int64) string { return f.besideNth(key, at, 1) }

func (f *Folder) besideNth(key string, at int64, n int) string {
	nth := ""
	if n > 1 {
		nth = fmt.Sprint(" ", n)
	}
	dir, name := path.Split(key)
	ext := path.Ext(name)
	if ext == name { // ".profile"
		ext = ""
	}
	return dir + strings.TrimSuffix(name, ext) + " (" + f.word + " " + time.UnixMilli(at).UTC().Format(oldTime) + nth + ")" + ext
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
// another device, it is fs.ErrNotExist. With ctx ended before a version is in its
// place nothing is changed.
func (f *Folder) Resolve(ctx context.Context, c Unresolved, a Answer) error {
	ctx, done, err := f.change(ctx)
	if err != nil {
		return err
	}
	defer done()
	return f.orClosed(f.resolve(ctx, c, a, time.Now(), nil))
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
		var key string
		if key, err = f.besides(ctx, c); err == nil && key != "" {
			err = f.bring(ctx, c.key, key, c.At, new(string))
		}
	}
	if err != nil {
		return err
	}
	return f.dismiss(c)
}

// besides is where to put the version that waited, "" if it is there already: two of one
// second are not to have one name.
func (f *Folder) besides(ctx context.Context, c Unresolved) (key string, err error) {
	was, err := (content{f}).Stat(c.key)
	for n := 1; err == nil; n++ {
		key = f.besideNth(c.Path, c.At.UnixMilli(), n)
		it, err := (content{f}).Stat(key)
		if errors.Is(err, fs.ErrNotExist) {
			return key, nil
		}
		if err != nil {
			return "", err
		}
		if it.Meta == metaDir || it.Size != was.Size {
			continue
		}
		var sums [2][]byte
		for i, k := range []string{key, c.key} {
			if sums[i], err = f.sum(ctx, k); err != nil {
				return "", err
			}
		}
		if bytes.Equal(sums[0], sums[1]) {
			return "", nil
		}
	}
	return "", err
}

func (f *Folder) sum(ctx context.Context, key string) ([]byte, error) {
	r, err := (content{f}).Open(key)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	h := sha256.New()
	_, err = io.Copy(h, disk.Until(ctx, io.NewSectionReader(r, 0, math.MaxInt64)))
	return h.Sum(nil), err
}

// dismiss takes the version that waited away.
func (f *Folder) dismiss(c Unresolved) error {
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
	return f.changed(c.key)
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
		f.ask()
	}
}

// ask has solve look at what waits.
func (f *Folder) ask() {
	select {
	case f.unsolved <- struct{}{}:
	default:
	}
}

func (f *Folder) isAwaited(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	was := f.awaited[key]
	delete(f.awaited, key)
	return was
}

// noAnswer is an error of the Resolver's: it is not asked again for it.
type noAnswer struct{ error }

func (e noAnswer) Unwrap() error { return e.error }

var againFirst, againLast = time.Second, 10 * time.Minute // from one try to the next

// solve has the Resolver answer what waits. What the folder did not let be done is tried
// again.
func (f *Folder) solve(ctx context.Context) {
	wait := againFirst
	for {
		all, err := f.Conflicts()
		if err != nil {
			f.unasked.Store(true) // a Scan that finds it there tells
		}
		again := err != nil
		for _, c := range all {
			for range 10 { // a file changed all the time is left for later
				if err = f.answer(ctx, c); ctx.Err() != nil || !errors.Is(err, yggsync.ErrChanged) {
					break
				}
			}
			_, no := errors.AsType[noAnswer](err)
			again = again || err != nil && !no && !errors.Is(err, fs.ErrNotExist) // deleted since: the user is to say
		}
		var due <-chan time.Time
		if !again {
			wait = againFirst
		} else {
			due = time.After(wait)
			wait = min(2*wait, againLast)
		}
		select {
		case <-ctx.Done():
			return
		case <-f.unsolved:
		case <-due:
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
		return f.dismiss(c)
	}
	now := filepath.Join(f.dir, filepath.FromSlash(c.Path))
	it, err := (content{f}).Stat(c.Path)
	if err != nil {
		return err
	}
	if it.Stamp != known.Stamp {
		_ = f.node.Changed(ctx, f.name, c.Path)
		return yggsync.ErrChanged
	}
	result, err := f.opts.Resolver(ctx, now, c.Earlier)
	if err != nil {
		return noAnswer{err}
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
	return f.dismiss(c)
}

// take makes the file result, from anywhere, the one at c.Path.
func (f *Folder) take(ctx context.Context, result string, c Unresolved, at time.Time, was yggsync.Item) error {
	src, err := os.Open(result)
	if err != nil {
		return noAnswer{err}
	}
	defer src.Close()
	fi, err := src.Stat()
	if err != nil {
		return noAnswer{err}
	}
	if !fi.Mode().IsRegular() {
		return noAnswer{fmt.Errorf("folder: the Resolver's %s is not a file", result)}
	}
	r, err := f.open()
	if err != nil {
		return err
	}
	defer r.Close()
	if err := f.room(fi.Size()); err != nil {
		return err
	}
	tmp, err := f.write(r, disk.Until(ctx, src), fi.Size())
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
	return f.changed(c.Path)
}
