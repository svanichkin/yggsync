package folder

import (
	"bytes"
	"cmp"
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
	"github.com/svanichkin/yggsync/internal/solve"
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
		return fmt.Sprintf("%s/%d-%d-%.8s/%s", conflicts, earlier.Modified, later.Modified, earlier.ID, earlier.Key)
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
	when  int64  // At
	later int64  // when the later one was changed
	now   string // the stamp of the one in place, "" for none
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
		b, _, ok3 := strings.Cut(b, "-") // then what it is
		earlier, err1 := strconv.ParseInt(a, 10, 64)
		later, err2 := strconv.ParseInt(b, 10, 64)
		if ok && ok2 && ok3 && err1 == nil && err2 == nil {
			out = append(out, Unresolved{key, filepath.Join(f.dir, filepath.FromSlash(p)), time.UnixMilli(earlier), p, earlier, later, ""})
		}
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		err = nil
	}
	slices.SortFunc(out, func(a, b Unresolved) int {
		return cmp.Or(cmp.Compare(a.when, b.when), strings.Compare(a.key, b.key))
	})
	for i := range out {
		// One that cannot be looked at is no better known to Resolve.
		if it, err := (content{f}).Stat(out[i].Path); err == nil {
			out[i].now = settledStamp(it.Stamp)
		}
	}
	return out, err
}

func settledStamp(s string) string { return strings.TrimSuffix(s, yggsync.Unsettled) }

// Answer is what to do with a version that waits.
type Answer int

const (
	Later   Answer = iota // leave the one in place
	Earlier               // put the one that waits in its place
	Both                  // leave it, and put the other beside, as KeepBoth
)

// Resolve ends a conflict on every device. Of one resolved already, here or on
// another device, it is fs.ErrNotExist. Earlier is yggsync.ErrChanged if the file in place
// is not as it was when Conflicts was called: call that again. With ctx ended before a version is in its
// place nothing is changed.
func (f *Folder) Resolve(ctx context.Context, c Unresolved, a Answer) error {
	ctx, done, err := f.change(ctx)
	if err != nil {
		return err
	}
	defer done()
	if err = f.node.Settled(ctx, f.name, c.Path); err == nil {
		err = f.resolve(ctx, c, a, time.Now(), nil)
	}
	return f.orClosed(err)
}

// answered is what a Resolver's answer was made of: the file in place, by its stamp, and
// the contents of the two.
type answered struct {
	stamp string
	of    [2]string
}

func (f *Folder) resolve(ctx context.Context, c Unresolved, a Answer, at time.Time, as *answered) error {
	if _, err := (content{f}).Stat(c.key); err != nil {
		return err
	}
	var err error
	switch a {
	case Earlier:
		if as == nil {
			now, no := (content{f}).Stat(c.Path)
			if no != nil && !errors.Is(no, fs.ErrNotExist) {
				return no
			}
			if settledStamp(now.Stamp) != c.now {
				return yggsync.ErrChanged
			}
			err = f.bring(ctx, c.key, c.Path, at, &now.Stamp)
			break
		}
		var it yggsync.Item
		if it, err = f.copyTo(ctx, c.key, c.Path, at, &as.stamp); err == nil {
			err = f.told(it, as.of)
		}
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
	if hidden(it.Key) || f.isAwaited(it.Key) {
		f.unsolved.Ask()
	}
}

func (f *Folder) isAwaited(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	was := f.awaited[key]
	delete(f.awaited, key)
	return was
}

func (f *Folder) answer(ctx context.Context, c Unresolved) error {
	if err := f.node.Settled(ctx, f.name, c.Path); err != nil {
		return err
	}
	f.mu.Lock()
	f.awaited[c.Path] = true
	f.mu.Unlock()
	known, ok := f.node.Item(f.name, c.Path)
	waits, there := f.node.Item(f.name, c.key)
	if ok && there && slices.Contains(known.Of[:], waits.ID) { // it has an answer: another device's, may be
		f.isAwaited(c.Path)
		return f.dismiss(c)
	}
	if !ok || known.Modified < c.later {
		return nil // the later version is on its way: Put tells
	}
	f.isAwaited(c.Path)
	now := filepath.Join(f.dir, filepath.FromSlash(c.Path))
	it, err := (content{f}).Stat(c.Path)
	if err != nil {
		return err
	}
	if it.Stamp != known.Stamp {
		_ = f.node.Changed(ctx, f.name, c.Path)
		return yggsync.ErrChanged
	}
	if !there {
		return yggsync.ErrChanged // the core is to look at it yet
	}
	if settledStamp(it.Stamp) != it.Stamp {
		// Its stamp is to be another one, and the answer would be to one changed since.
		if err := f.steady(ctx, c.Path); err != nil {
			return err
		}
		return yggsync.ErrChanged // look at it anew
	}
	as := &answered{it.Stamp, [2]string{known.ID, waits.ID}}
	return f.unsolved.Once(c.key, as.of, func() error {
		result, err := f.opts.Resolver(ctx, now, c.Earlier)
		if err != nil {
			return solve.NoAnswer{Err: err}
		}
		at := time.UnixMilli(c.later + 1) // over the two, by the clocks they were changed by
		switch {                          // by the files: one has many paths
		case sameAs(result, now):
			return f.resolve(ctx, c, Later, at, nil)
		case sameAs(result, c.Earlier):
			return f.resolve(ctx, c, Earlier, at, as)
		}
		if err := f.take(ctx, result, c, at, it, as.of); err != nil {
			return err
		}
		return f.dismiss(c)
	})
}

// steady waits until a file changed just now cannot change any more with no trace (recent),
// and has it read once more.
func (f *Folder) steady(ctx context.Context, key string) error {
	r, err := f.open()
	if err != nil {
		return err
	}
	defer r.Close()
	for {
		f.mu.Lock()
		fi, err := f.lstat(r, key)
		wait := err == nil && recent(fi)
		if err == nil && !wait {
			f.settle(key, fi)
		}
		f.mu.Unlock()
		if err != nil {
			return err
		}
		if !wait {
			return f.node.Changed(ctx, f.name, key)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(timeStep):
		}
	}
}

// sameAs is whether both paths are of one file.
func sameAs(a, b string) bool {
	x, err1 := os.Stat(a)
	y, err2 := os.Stat(b)
	return err1 == nil && err2 == nil && os.SameFile(x, y)
}

// told tells the core of the answer to a conflict, just put in its place.
func (f *Folder) told(it yggsync.Item, of [2]string) error {
	err := f.node.Answered(f.ctx, f.name, it, of)
	if f.ctx.Err() != nil { // as in changed
		err = nil
	}
	return errors.Join(err, f.changed(it.Key))
}

// take makes the file result, from anywhere, the one at c.Path.
func (f *Folder) take(ctx context.Context, result string, c Unresolved, at time.Time, was yggsync.Item, of [2]string) error {
	src, err := os.Open(result)
	if err != nil {
		return solve.NoAnswer{Err: err}
	}
	defer src.Close()
	fi, err := src.Stat()
	if err != nil {
		return solve.NoAnswer{Err: err}
	}
	if !fi.Mode().IsRegular() {
		return solve.NoAnswer{Err: fmt.Errorf("folder: the Resolver's %s is not a file", result)}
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
	if it, err = f.place(r, tmp, it, was.Stamp); err != nil {
		_ = r.Remove(tmp)
		return err
	}
	src.Close()
	_ = os.Remove(result)
	return f.told(it, of)
}
