// Package watch has the changes of a folder be seen at once, not at the next
// look through it:
//
//	go watch.Folder(ctx, docs) // in place of docs.Watch
//
// It is a module of its own, for programs with no need of it to go without
// what it stands on.
package watch

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/svanichkin/yggsync/folder"
)

var (
	quiet   = 2 * time.Second  // with no changes, for a file to be written whole
	longest = 15 * time.Second // to wait for that
	every   = 10 * time.Minute // look through it all the same
	check   = 5 * time.Second  // whether its disk is there
	most    = 10_000           // files where each takes a descriptor
)

var errMany = errors.New("watch: too many files for this system to watch")

// Folder scans f as it is changed, until ctx is done. Where the system cannot
// watch it, it is looked through as often as Options.Every says, as by f.Watch:
// so on a Mac, an iPhone and BSD with more than 10 000 files, for there each of
// them takes a descriptor; and on Linux past its fs.inotify.max_user_watches.
func Folder(ctx context.Context, f *folder.Folder) error {
	for ctx.Err() == nil {
		if err := watch(ctx, f); err != nil && ctx.Err() == nil {
			// As without us, for a while.
			c, stop := context.WithTimeout(ctx, every)
			_ = f.Watch(c)
			stop()
		}
	}
	return ctx.Err()
}

// watch returns nil when all is to be begun again: the folder went away, or was
// away and is back.
func watch(ctx context.Context, f *folder.Folder) error {
	at, err := os.Stat(f.Dir())
	if err != nil || f.Waiting() {
		if err := pause(ctx, check); err != nil {
			return err
		}
		_ = f.Scan(ctx)
		return nil
	}
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	defer w.Close()
	files := 0
	if err := add(w, f, f.Dir(), &files); err != nil {
		return err
	}
	_ = f.Scan(ctx) // what changed before it was watched

	look := time.NewTimer(every)
	defer look.Stop()
	there := time.NewTicker(check)
	defer there.Stop()
	var first time.Time // of the changes not scanned yet
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-there.C:
			if now, err := os.Stat(f.Dir()); err != nil || !os.SameFile(at, now) || f.Waiting() {
				_ = f.Scan(ctx)
				return nil
			}
		case <-look.C:
			_ = f.Scan(ctx)
			first = time.Time{}
			look.Reset(every)
		case err, ok := <-w.Errors: // changes were lost
			if !ok {
				return errors.New("watch: ended")
			}
			if err != nil && !errors.Is(err, fsnotify.ErrEventOverflow) {
				return err
			}
			look.Reset(0)
		case e, ok := <-w.Events:
			if !ok {
				return errors.New("watch: ended")
			}
			rel, err := filepath.Rel(f.Dir(), e.Name)
			if err != nil {
				continue
			}
			fi, err := os.Lstat(e.Name)
			dir := err == nil && fi.IsDir()
			if f.Skips(filepath.ToSlash(rel), dir) {
				continue
			}
			if dir && e.Has(fsnotify.Create) {
				if err := add(w, f, e.Name, &files); err != nil {
					return err
				}
			}
			if first.IsZero() {
				first = time.Now()
			}
			look.Reset(max(0, min(quiet, longest-time.Since(first))))
		}
	}
}

// add watches a folder and all in it.
func add(w *fsnotify.Watcher, f *folder.Folder, dir string, files *int) error {
	each := runtime.GOOS != "linux" && runtime.GOOS != "android" && runtime.GOOS != "windows"
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // gone since, or not to be read: Scan tells of it
		}
		rel, err := filepath.Rel(f.Dir(), p)
		if err != nil {
			return err
		}
		if rel != "." && f.Skips(filepath.ToSlash(rel), d.IsDir()) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if *files++; each && *files > most {
			return errMany
		}
		if !d.IsDir() {
			return nil
		}
		if err := w.Add(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return nil
	})
}

func pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
