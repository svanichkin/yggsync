// Package folder keeps a folder of files the same on several devices.
//
//	docs, err := folder.Share(n, "docs", "/Users/anna/Docs", folder.Options{})
//	go docs.Watch(ctx)
//	go n.Serve(ctx)
//
// Files, folders (empty ones too), the time of change, "executable" and the
// files' attributes (tags, comments, "downloaded from the internet") are synced;
// links, owners and rights are not. But what only its owner may read, a key
// (mode 0600), is so on the other devices too, from the start; opened on one of
// them, it stays closed on the others.
//
// It keeps things of its own in the folder's ".yggsync": the versions replaced
// and deleted (Old), files that come, what this system cannot keep. Nothing in
// it is encrypted.
package folder

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/disk"
)

const (
	service     = ".yggsync"
	idFile      = service + "/id"
	stateFile   = service + "/state"
	closingFile = service + "/closing" // see closing
	tmpDir      = service + "/tmp"
	oldDir      = service + "/old"
	conflicts   = service + "/conflicts"

	waitEvery = 5 * time.Second // for a disk not connected
	partLife  = 7 * 24 * time.Hour
)

// Options are a Folder's. Conflict, Rule, Text and CopyWord are to be the same
// on all the devices.
type Options struct {
	// Conflict is what becomes of the earlier of two versions of a file changed
	// apart; the later one takes its place in any case. A text changed in
	// different places is merged before that (Text).
	Conflict Conflict
	// Rule, if set, says it for each file.
	Rule func(path string) Conflict
	// Resolver, if set, makes one file of two by itself, whatever it takes: a
	// program, a neural network. It gets the paths of the file in place and of
	// the earlier version, not to be written to, and gives the path of the
	// result: one of the two, or a new file, that is taken away. It works on
	// what waits (Ask, that Newest then means too), one at a time, and holds
	// nothing up. It is needed on one of the devices only. After an error the
	// two go on waiting (Conflicts).
	Resolver func(ctx context.Context, now, earlier string) (result string, err error)
	// Text says which files are merged line by line, of 1 MiB at most (nil: by
	// their extensions; see IsText). Their past versions are kept in the node's
	// folder.
	Text func(path string) bool
	// CopyWord is the word in the name of a copy ("": "conflict").
	CopyWord string
	// Skip says what is not synced here. It stays as it is, on every device.
	Skip func(path string, dir bool) bool
	// Attrs says which attributes are synced here (nil: all). Their names are
	// as "mac:com.apple.metadata:_kMDItemUserTags", "linux:user.x",
	// "win:Zone.Identifier", "hidden", "locked", "private".
	Attrs func(name string) bool
	// KeepOld is how long versions replaced and deleted are kept (0: 30 days;
	// less: not at all).
	KeepOld time.Duration
	// Every is how often Watch looks through the folder (0: a minute).
	Every time.Duration
	// Adopt: this is the folder from now on, though it is not the one there was.
	// What it has not is taken from the other devices, not deleted there.
	Adopt bool
}

// Folder is a folder shared.
type Folder struct {
	node   *yggsync.Node
	name   string
	dir    string
	id     string
	idFile atomic.Pointer[fs.FileInfo] // as it was read last
	opts   Options
	word   string
	ctx    context.Context // ends with Close
	stop   context.CancelFunc
	lock   io.Closer
	ended  sync.WaitGroup
	close  func() error // once

	useMu sync.Mutex
	over  bool           // Close was called
	uses  sync.WaitGroup // of enter

	loadMu     sync.Mutex
	loaded     atomic.Bool  // the state is read: a folder may be away at first
	stateLost  atomic.Bool  // it was not whole: the attributes are to be asked of the others first
	attributes func() error // ends the sharing of the attributes; loadMu

	unsolved chan struct{} // there may be something for the Resolver
	unasked  atomic.Bool   // it could not be seen what waits

	swapMu sync.Mutex      // after mu
	whole  atomic.Bool     // no file is out of its place, put aside for another (finish)
	swaps  map[string]bool // notes of replacements done, that may not be on the disk yet

	mu        sync.Mutex // the folder's changes, and all below
	probed    bool
	walked    bool              // disk is of what is there
	anyCase   bool              // the disk takes "A" and "a" for one
	noExec    bool              // it keeps no "executable"
	doubles   bool              // macOS keeps attributes in files beside (isDouble)
	attrsShow bool              // a change of an attribute shows in the stamp
	strict    bool              // nobody else may read what this user makes (umask)
	unsure    bool              // what is closed here may be so by this user's umask alone (state.Private)
	sure      map[string]bool   // but of these paths it is known
	noted     bool              // closing has noted something since the state was written
	fitted    bool              // fit was done
	disk      map[string]string // by key: where it is, when it is not at the key
	exact     map[string]bool   // names seen on the disk to the letter (anyCase)
	said      map[string]twin   // stamps our own changes made another
	fresh     map[string]string // stamps of files read just after a change (recent)
	awaited   map[string]bool   // files whose conflict came before the later version
	copies    map[string]bool   // the keys of copies to be made here of a version that lost
	taken     map[string]int64  // for the Resolver: the times of what other devices put here
	state     state
	dirty     bool
	touched   map[string]bool // folders whose names are to be on the disk
	snap      *tree           // of the Scan that goes on
	attrsAt   map[string]cachedAttrs
	toldOf    map[string]bool // problems of the last Scan
	expireAt  time.Time
}

type twin struct{ real, said string }

// state is what the system does not keep, in a file.
type state struct {
	Wait  map[string]int64           `json:"wait,omitempty"`  // folders deleted that are not empty yet, since when
	Made  map[string]bool            `json:"made,omitempty"`  // folders made for what is in them; their own record is to come, or was deleted
	Held  map[string]map[string]held `json:"held,omitempty"`  // attributes, by path
	Early map[string]bool            `json:"early,omitempty"` // paths in Held of no file yet
	Files map[string]string          `json:"files,omitempty"` // which file each path in Held is of, to know it under a new name
	None  map[string]bool            `json:"none,omitempty"`  // paths whose record is there, and is of no attributes
	// Private: what is closed for this device alone is in Held. Not so when the
	// state was lost.
	Private bool `json:"private,omitempty"`
	// Nth goes up with each state that has what closing had noted.
	Nth uint64 `json:"nth,omitempty"`
}

func (s *state) init() {
	if s.Wait == nil {
		s.Wait = map[string]int64{}
	}
	if s.Made == nil {
		s.Made = map[string]bool{}
	}
	if s.Held == nil {
		s.Held = map[string]map[string]held{}
	}
	if s.Early == nil {
		s.Early = map[string]bool{}
	}
	if s.Files == nil {
		s.Files = map[string]string{}
	}
	if s.None == nil {
		s.None = map[string]bool{}
	}
}

func short(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:12])
}

// Share keeps the folder dir the same on all the devices that share one of
// that name. The first time it has to be there; later, while it is not (its
// disk is not connected), it is waited for. One folder is to have one name, on
// one node: while a program has it, another gets yggsync.ErrInUse. The node's own
// folder is neither to be in it nor around it (ErrOverlap): its key would go to
// the others.
func Share(n *yggsync.Node, name, dir string, opts Options) (shared *Folder, err error) {
	dir, err = filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := separate(dir, n.Dir()); err != nil {
		return nil, err
	}
	if opts.KeepOld == 0 {
		opts.KeepOld = 30 * 24 * time.Hour
	}
	if opts.Every == 0 {
		opts.Every = time.Minute
	}
	if opts.Resolver != nil && opts.Conflict == Newest {
		opts.Conflict = Ask
	}
	if opts.Text == nil {
		opts.Text = IsText
	}
	f := &Folder{
		node: n, name: name, dir: dir, opts: opts, word: opts.CopyWord, unsolved: make(chan struct{}, 1),
		disk: map[string]string{}, exact: map[string]bool{}, said: map[string]twin{}, fresh: map[string]string{}, awaited: map[string]bool{}, taken: map[string]int64{}, copies: map[string]bool{}, sure: map[string]bool{}, swaps: map[string]bool{},
		touched: map[string]bool{}, attrsAt: map[string]cachedAttrs{},
	}
	if f.word == "" {
		f.word = "conflict"
	}
	f.state.init()

	// The folder's id is in it, and in the node's own folder too: so another
	// one in its place, or the empty place of a disk, is known.
	known := filepath.Join(n.Dir(), "folder", short(name))
	was, err := os.ReadFile(known)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	there, idErr := readID(dir)
	anew := len(was) == 0 || opts.Adopt && string(was) != there
	whole := false
	err = nil
	switch {
	case !anew:
		f.id = string(was)
		if there == f.id {
			whole, err = f.load(func(name string) ([]byte, error) { return os.ReadFile(filepath.Join(dir, filepath.FromSlash(name))) })
		} else {
			whole = true // of its state open sees, when it is back
		}
	case idErr != nil && !errors.Is(idErr, fs.ErrNotExist):
		return nil, idErr
	default:
		if fi, err := os.Stat(dir); err != nil {
			return nil, err
		} else if !fi.IsDir() {
			return nil, fmt.Errorf("folder: %s is not a folder", dir)
		}
		if f.id = there; f.id == "" {
			f.id = rand.Text()
			f.state.Private, f.dirty = true, true
		}
		f.loaded.Store(true)
	}
	if err != nil {
		return nil, err
	}
	f.lock, err = disk.LockUser(short(f.id + realPath(dir)))
	if errors.Is(err, disk.ErrLocked) {
		return nil, fmt.Errorf("%w: %s", yggsync.ErrInUse, dir)
	}
	var noLock error
	if errors.Is(err, disk.ErrNoLock) {
		noLock, err = fmt.Errorf("%w: %s: %w", yggsync.ErrNoLock, dir, err), nil
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			f.lock.Close()
		}
	}()
	err = n.Share(name, content{f}, yggsync.Options{Copy: f.copy, Merge: mergeText, Merges: f.merges, Anew: anew})
	if err != nil {
		return nil, err
	}
	files := n.Unsharer(name)
	// Attributes this system does not keep were in the state: with it lost they
	// are asked of the others.
	err = n.Share(name+"#attrs", attrs{f}, attrsOptions(anew || !whole))
	if err != nil {
		return nil, errors.Join(err, files())
	}
	f.attributes = n.Unsharer(name + "#attrs")
	if anew {
		err = os.MkdirAll(filepath.Join(dir, service), 0o700)
		if err == nil {
			hide(filepath.Join(dir, service))
			err = disk.Write(filepath.Join(dir, idFile), []byte(f.id))
		}
		if err == nil {
			err = n.Within(func() error { return disk.Write(known, []byte(f.id)) })
		}
		if err != nil {
			return nil, errors.Join(err, files(), f.attributes())
		}
	}
	if noLock != nil {
		n.Failed(name, "", noLock)
	}
	ctx, stop := context.WithCancel(context.Background())
	f.ctx, f.stop = ctx, stop
	f.close = sync.OnceValue(func() error {
		f.useMu.Lock()
		f.over = true
		f.useMu.Unlock()
		f.stop()
		f.ended.Wait()
		f.uses.Wait()
		err := errors.Join(files(), f.attributes())
		_ = f.lock.Close() // of a file nothing was written to
		return err
	})
	f.clean()
	_ = f.Scan(ctx) // told to Config.OnError, or waited for; and looked at again
	if opts.Resolver != nil {
		f.ended.Go(func() { f.solve(ctx) })
	}
	return f, nil
}

// ErrOverlap: the folder is the node's own (yggsync.Config.Dir), or one of them
// is in the other.
var ErrOverlap = errors.New("folder: the folder shared and the node's own are not apart")

// separate is nil if neither of the two is in the other. They are compared as the
// system has them: by another name, a link, in other letters, it is the same
// folder. One that is not there is looked at by those it would be in.
func separate(dir, own string) error {
	within := func(p, in string) bool {
		top, err := os.Stat(in)
		if err != nil {
			return false // nothing is in it
		}
		for p = realPath(p); ; p = filepath.Dir(p) {
			if fi, err := os.Stat(p); err == nil && os.SameFile(fi, top) {
				return true
			}
			if p == filepath.Dir(p) {
				return false
			}
		}
	}
	if within(own, dir) || within(dir, own) {
		return fmt.Errorf("%w: %s and %s", ErrOverlap, dir, own)
	}
	return nil
}

// realPath is dir with no links on the way, as far as it is there.
func realPath(dir string) string {
	for p := dir; ; p = filepath.Dir(p) {
		if r, err := filepath.EvalSymlinks(p); err == nil {
			return r + dir[len(p):]
		}
		if p == filepath.Dir(p) {
			return dir
		}
	}
}

func readID(dir string) (string, error) {
	b, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(idFile)))
	return string(b), err
}

// load reads the state; whole: it was there.
func (f *Folder) load(read func(name string) ([]byte, error)) (whole bool, _ error) {
	b, err := read(stateFile)
	c, err2 := read(closingFile)
	if err2 != nil && !errors.Is(err2, fs.ErrNotExist) {
		return false, err2
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	whole = err == nil && json.Unmarshal(b, &f.state) == nil
	if !whole {
		f.state = state{}
	}
	f.state.init()
	f.killed(c)
	f.loaded.Store(true)
	return whole, nil
}

// loadLate is load of a folder that was away as it was shared: before anything is
// done with it.
func (f *Folder) loadLate(r *os.Root) error {
	if f.loaded.Load() {
		return nil
	}
	f.loadMu.Lock()
	defer f.loadMu.Unlock()
	if f.loaded.Load() {
		return nil
	}
	lost := f.stateLost.Swap(true) // nobody is to see it as whole before it is known
	whole, err := f.load(r.ReadFile)
	f.stateLost.Store(err == nil && !whole || err != nil && lost)
	return err
}

// shareAttrs has the attributes be asked of the others (Options.Anew): the state,
// with those this system does not keep, was not there when the folder came back.
// Until then the core is told that they are away.
func (f *Folder) shareAttrs() error {
	f.loadMu.Lock()
	defer f.loadMu.Unlock()
	if !f.stateLost.Load() {
		return nil
	}
	name := f.name + "#attrs"
	if err := f.attributes(); err != nil {
		f.node.Failed(name, "", err)
	}
	f.stateLost.Store(false)
	err := f.node.Share(name, attrs{f}, attrsOptions(true))
	if err != nil {
		f.stateLost.Store(true)
		return err
	}
	f.attributes = f.node.Unsharer(name)
	return nil
}

func attrsOptions(anew bool) yggsync.Options {
	return yggsync.Options{Conflict: yggsync.Newest, Merge: mergeAttrs, Anew: anew}
}

// ErrClosed: the Folder was closed (Close). It may be another program's by now.
var ErrClosed = errors.New("folder: it is closed")

// enter begins something the app asked for, that Close is to wait for.
func (f *Folder) enter() (done func(), err error) {
	f.useMu.Lock()
	defer f.useMu.Unlock()
	if f.over {
		return nil, ErrClosed
	}
	f.uses.Add(1)
	return f.uses.Done, nil
}

// change is enter for what changes the files: only while the core can take it. The
// context ends with the sharing too.
func (f *Folder) change(ctx context.Context) (in context.Context, done func(), err error) {
	end, err := f.enter()
	if err != nil {
		return nil, nil, err
	}
	if err = ctx.Err(); err == nil {
		err = f.node.Changed(ctx, f.name) // the node was closed, not this
	}
	if err != nil {
		end()
		return nil, nil, err
	}
	in, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(f.ctx, cancel)
	return in, func() { stop(); cancel(); end() }, nil
}

// orClosed is err, or ErrClosed if it came of the end of the sharing.
func (f *Folder) orClosed(err error) error {
	if errors.Is(err, context.Canceled) && f.ctx.Err() != nil {
		return ErrClosed
	}
	return err
}

// open is the folder, if it is there: each thing done with it begins so, and
// keeps no hold on its disk between.
func (f *Folder) open() (*os.Root, error) {
	r, err := os.OpenRoot(f.dir)
	if err != nil {
		if errors.Is(err, fs.ErrPermission) {
			return nil, err
		}
		f.unplugged()
		return nil, fmt.Errorf("%w: %w", yggsync.ErrAway, err)
	}
	if err = f.here(r); errors.Is(err, yggsync.ErrAway) {
		f.unplugged()
	}
	if err == nil {
		err = f.loadLate(r)
	}
	if err == nil {
		err = f.finish(r)
	}
	if err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

// unplugged is of a folder that is not there: what its disk has of the last changes is
// not known.
func (f *Folder) unplugged() {
	f.swapMu.Lock()
	defer f.swapMu.Unlock()
	clear(f.swaps)
	f.whole.Store(false)
}

// finish puts back the files that are out of their places, for the program ended, or
// the disk was gone, as they were replaced: else they were ones deleted, for all.
func (f *Folder) finish(r *os.Root) error {
	if f.whole.Load() {
		return nil
	}
	f.swapMu.Lock()
	defer f.swapMu.Unlock()
	es, err := entries(r, tmpDir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) && !notFolder(err) {
		return err
	}
	for _, e := range es {
		if p := tmpDir + "/" + e.Name(); strings.HasPrefix(e.Name(), "swap-") && !f.swaps[p] {
			if err := unswap(r, p); err != nil {
				return err
			}
		}
	}
	f.whole.Store(true)
	return nil
}

// here is nil if r is the folder still.
func (f *Folder) here(r *os.Root) error {
	fi, err := r.Lstat(idFile)
	if was := f.idFile.Load(); err == nil && was != nil && os.SameFile(fi, *was) && realStamp(fi) == realStamp(*was) {
		return nil // read before
	}
	b, err := r.ReadFile(idFile)
	if errors.Is(err, fs.ErrPermission) {
		return err
	}
	if err != nil || string(b) != f.id {
		return fmt.Errorf("%w: %s is not the folder it was", yggsync.ErrAway, f.dir)
	}
	if err := separate(f.dir, f.node.Dir()); err != nil { // another disk, another place
		return err
	}
	if fi != nil {
		f.idFile.Store(&fi)
	}
	return nil
}

// Waiting reports whether the folder is not there now: its disk is not
// connected. Nothing is sent, taken or deleted meanwhile.
func (f *Folder) Waiting() bool { return f.node.Waiting(f.name) }

// Scan looks through the folder for what was changed. While the folder is not
// there (Waiting) it does nothing, and gives yggsync.ErrAway. Any other error is
// told to yggsync.Config.OnError too; a file that cannot be synced as it is (its
// name), once while it lasts.
func (f *Folder) Scan(ctx context.Context) error {
	done, err := f.enter()
	if err != nil {
		return err
	}
	defer done()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(f.ctx, cancel)() // Close does not wait for all of it
	if err = f.scan(ctx); err != nil && f.ctx.Err() != nil {
		return ErrClosed
	}
	return err
}

func (f *Folder) scan(ctx context.Context) error {
	f.whole.Store(false) // its disk may have been gone, and nobody saw it
	err := separate(f.dir, f.node.Dir())
	var t *tree
	if err == nil {
		t, err = f.look(ctx)
	}
	if err == nil {
		err = f.shareAttrs()
	}
	if err == nil {
		var news bool
		var wrong error
		if news, wrong = f.fit(); wrong != nil && !errors.Is(wrong, yggsync.ErrAway) {
			f.node.Failed(f.name, "", wrong)
		}
		if news { // their stamps are other ones by now
			t, err = f.look(ctx)
		}
	}
	if err != nil {
		if errors.Is(err, yggsync.ErrAway) {
			_ = f.node.Scan(ctx, f.name) // the core is to know that it waits
			_ = f.node.Scan(ctx, f.name+"#attrs")
		} else if ctx.Err() == nil {
			f.node.Failed(f.name, "", err)
		}
		return err
	}
	var problems []error
	told := map[string]bool{}
	for _, p := range t.problems {
		problems = append(problems, p.err)
		told[p.key+": "+p.err.Error()] = true
	}
	f.mu.Lock()
	told, f.toldOf = f.toldOf, told
	f.mu.Unlock()
	for _, p := range t.problems {
		if !told[p.key+": "+p.err.Error()] {
			f.node.Failed(f.name, p.key, p.err)
		}
	}
	f.mu.Lock()
	f.snap = t
	f.mu.Unlock()
	err = errors.Join(f.node.Scan(ctx, f.name), f.node.Scan(ctx, f.name+"#attrs"))
	f.mu.Lock()
	f.snap = nil
	due := time.Now().After(f.expireAt)
	f.mu.Unlock()
	if due {
		f.clean()
	}
	if f.unasked.Swap(false) {
		f.ask()
	}
	return errors.Join(append(problems, err)...)
}

// Dir is where the folder is.
func (f *Folder) Dir() string { return f.dir }

// Skips reports whether a path in the folder is not synced: by Options.Skip, or
// for it is the system's own or this package's.
func (f *Folder) Skips(path string, dir bool) bool {
	return path == service || strings.HasPrefix(path, service+"/") || f.skipped(path, dir)
}

// Watch scans the folder time and again until ctx is done. While its disk is
// not connected, it looks often whether it is back.
func (f *Folder) Watch(ctx context.Context) error {
	for {
		wait := f.opts.Every
		if f.Waiting() {
			wait = min(wait, waitEvery)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		if f.Waiting() {
			r, err := f.open()
			if err != nil {
				continue
			}
			r.Close()
		}
		_ = f.Scan(ctx) // told to Config.OnError
	}
}

// Forget gives up a folder that is not to be shared here again, after its Close:
// see yggsync.Node.Forget. The files stay, those in ".yggsync" too.
func Forget(n *yggsync.Node, name string) error {
	if err := errors.Join(n.Forget(name), n.Forget(name+"#attrs")); err != nil {
		return err
	}
	if err := n.Within(func() error { return os.Remove(filepath.Join(n.Dir(), "folder", short(name))) }); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// Close ends the sharing. The files stay. Called again it gives the same error,
// and does nothing to one shared since under the same name.
func (f *Folder) Close() error { return f.close() }

// flush has all that was done be on the disk.
func (f *Folder) flush() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.dirty && len(f.touched) == 0 {
		return nil
	}
	r, err := f.open()
	if err != nil {
		return err
	}
	defer r.Close()
	if f.dirty {
		if f.noted {
			f.state.Nth++
			f.noted = false
		}
		b, err := json.Marshal(f.state)
		if err != nil {
			return err
		}
		tmp := stateFile + ".new"
		w, err := r.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		_, err = w.Write(b)
		if err := errors.Join(err, syncSoft(w), w.Close()); err != nil {
			return err
		}
		if err := r.Rename(tmp, stateFile); err != nil {
			return err
		}
		if err := r.Remove(closingFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		f.touched[service] = true
	}
	for d := range f.touched {
		if err := syncNames(r, d); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	if err := syncAll(r); err != nil {
		return err
	}
	f.dirty = false
	clear(f.touched)
	f.swapMu.Lock()
	defer f.swapMu.Unlock()
	for s := range f.swaps {
		_ = r.Remove(s)
	}
	clear(f.swaps)
	return nil
}

func (f *Folder) touch(p string) { f.touched[path.Dir(p)] = true }

// clean clears away what was left of transfers, and versions kept for long
// enough.
func (f *Folder) clean() {
	f.mu.Lock()
	defer f.mu.Unlock()
	first := f.expireAt.IsZero()
	f.expireAt = time.Now().Add(time.Hour)
	r, err := f.open()
	if err != nil {
		return
	}
	defer r.Close()
	for _, e := range list(r, tmpDir) {
		p := tmpDir + "/" + e.Name()
		if strings.HasPrefix(e.Name(), "swap-") { // finish
			continue
		}
		fi, err := r.Lstat(p)
		if err == nil && (first && strings.HasPrefix(e.Name(), "put-") || time.Since(fi.ModTime()) > partLife) {
			_ = r.RemoveAll(p)
		}
	}
	for _, e := range list(r, oldDir) {
		if at, _, ok := parseOld(e.Name()); ok && (f.opts.KeepOld < 0 || time.Since(at) > f.opts.KeepOld) {
			removeAll(r, oldDir+"/"+e.Name())
		}
	}
}

// list is what could be read of the folder: for what is only cleared away.
func list(r *os.Root, dir string) []fs.DirEntry {
	es, _ := entries(r, dir)
	return es
}

func entries(r *os.Root, dir string) ([]fs.DirEntry, error) {
	d, err := r.Open(dir)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	return readDir(d)
}

var readDir = func(d *os.File) ([]fs.DirEntry, error) { return d.ReadDir(-1) } // tests have it fail

// removeAll is r.RemoveAll, of locked files too.
func removeAll(r *os.Root, p string) {
	if r.RemoveAll(p) == nil {
		return
	}
	for _, e := range list(r, p) {
		q := p + "/" + e.Name()
		if e.IsDir() {
			removeAll(r, q)
		} else {
			unlock(r, q)
		}
	}
	_ = r.RemoveAll(p)
}
