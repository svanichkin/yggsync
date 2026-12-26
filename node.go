// Package yggsync keeps collections of items the same on several devices,
// each of which may be off the network at any time and change anything
// meanwhile. There is no server and no main device: any two that meet bring
// each other up to date, with what they took from others too.
//
// What an item is, a Source tells: a file in a folder, a token, a card. The
// core knows its key, its bytes and its version (Version), and settles what
// was changed on two devices apart (Options). The devices talk over
// Yggdrasil: through the app's own node (Network), or the one installed on
// the computer.
//
//	n, err := yggsync.Open(yggsync.Config{Dir: dir})
//	err = n.Share("notes", source, yggsync.Options{})
//	err = n.Add("201:…")           // another device
//	err = n.Scan(ctx, "notes")     // what was changed here
//	err = n.Sync(ctx)              // once; or n.Serve(ctx), for good
package yggsync

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/svanichkin/yggsync/internal/disk"
)

// Config is what a Node is opened with.
type Config struct {
	// Dir is the node's own folder: indexes, downloads not finished, and the
	// key, if it is made here. Neither inside a folder that is synced nor
	// around one.
	Dir string
	// Network is the app's Yggdrasil node. nil: the Yggdrasil installed on
	// the computer.
	Network Network
	// Port is the port of every device (0: Port).
	Port int
	// Address is this device's Yggdrasil address, its name to the others.
	// "": as Network, or the computer's Yggdrasil, has it.
	Address string
	// Key signs what is changed here. nil: one made at the first opening and
	// kept in Dir; the others learn it as they meet this device. With the
	// Yggdrasil node's own (ygg.Node.Config.PrivateKey) there is nothing to
	// learn: the address is made of it. The choice is for good.
	Key ed25519.PrivateKey
	// Keep is how long the history is kept at the least (0: 30 days); what
	// one of the devices has not got yet is kept longer. See Trim.
	Keep time.Duration
	// OnChange tells of an item another device's change was put into.
	OnChange func(collection, key string)
	// OnError tells of an item that could not be taken or read (key "": of
	// the whole collection). It is tried again, unless err is ErrRefused.
	//
	// OnChange and OnError may ask the node anything, and change things. What
	// waits for them to return is to be called in a goroutine: Unshare, Close, of
	// the node or of what is shared, and a Session's Pull and Sync.
	OnError func(collection, key string, err error)
}

// Conflict is what becomes of an item changed on two devices apart.
type Conflict int

const (
	// KeepBoth: the later change stays, the other is put beside it as
	// "name.conflict-<when>-<which>.ext".
	KeepBoth Conflict = iota
	// Newest: the later change stays, the other is gone. For what must not
	// lie about in copies: tokens, settings.
	Newest
)

// Options are a collection's.
type Options struct {
	Conflict Conflict
	// Copy, if set, decides instead of Conflict, for each item: it gives the
	// key the earlier of the two is put at, or "" for it to be gone. The same
	// on every device for the same two, best with the time of the change in
	// it. (Stamp is not set in them.)
	Copy func(earlier, later Item) string
	// Merge makes one content of two, if set; on an error Conflict decides.
	// base is the last content both came from, nil when it is not known.
	// Of two devices that meet, one merges (the lower address) and the other
	// takes the result, so all of them must have a Merge or none. Items over
	// 16 MiB are not merged. Contents to merge from are kept in Config.Dir.
	// ErrUnmerged: the two are not to be made one; any other error is told to
	// Config.OnError besides.
	Merge func(key string, base, earlier, later []byte) ([]byte, error)
	// Merges says which items Merge is for (nil: all), the same on every
	// device: only their contents are kept.
	Merges func(Item) bool
	// Anew forgets what was known of the collection here: what the source has
	// is joined with what the others have, and what it has not is taken from
	// them, not deleted there. For a source that lost its items, or is
	// another one.
	Anew bool
}

// ErrUnmerged is what a Merge returns to leave it to the conflict's rule.
var ErrUnmerged = errors.New("yggsync: not to be merged")

// Node is this device: its collections and its sessions with the others.
type Node struct {
	cfg     Config
	network Network
	key     ed25519.PrivateKey
	address string
	now     func() time.Time
	journal *journal
	lock    io.Closer // of cfg.Dir

	mu       sync.Mutex
	cols     map[string]*collection
	sessions map[*Session]bool
	nth      uint64 // the last session's
	devices  map[string]bool
	self     self
	unsaved  bool // self is not on the disk as it is here
	closed   bool
	inDir    sync.WaitGroup // what goes on with the files of cfg.Dir, begun before closed
	closing  sync.Once
	closeErr error           // what Close gives, each time
	ctx      context.Context // ends with Close
	end      context.CancelFunc
	budgets  map[string]*budget // by device, while it has sessions
	wake     chan struct{}      // the devices changed: Serve looks again
}

type collection struct {
	name string
	dir  string // its name in files
	src  Source
	opts Options

	mu    sync.Mutex // the index, and any change of the source by the core
	idx   *index
	keys  map[string]*keyLock
	keyMu sync.Mutex
	apart map[string]chan struct{} // items whose conflict is being settled, one side put beside; keyMu
	turns map[string]*turns
	uses  *uses
	// finish ends the sharing, once; whoever calls it, it returns when the
	// source is not used any more, and gives the same error.
	finish func() error

	tell  func(key string, err error) // to Config.OnError
	notes []note                      // to be told of by unlock

	reminded bool        // remindedLocked has told
	closed   bool        // Unshare, Close
	away     atomic.Bool // ErrAway
}

type note struct {
	key string
	err error
}

// failedLocked tells Config.OnError, when c.mu is let go of: the app may ask
// the node then.
func (c *collection) failedLocked(key string, err error) {
	c.notes = append(c.notes, note{key, err})
}

// unlock is the end of each hold of c.mu.
func (c *collection) unlock() {
	notes := c.notes
	c.notes = nil
	c.mu.Unlock()
	for _, x := range notes {
		c.tell(x.key, x.err)
	}
}

// merges reports whether these are to be merged.
func (c *collection) merges(rs ...*Record) bool {
	for _, r := range rs {
		if c.opts.Merge == nil || r.Deleted || r.Size > mergeMax || c.opts.Merges != nil && !c.opts.Merges(r.item()) {
			return false
		}
	}
	return true
}

func (r *Record) item() Item {
	it := Item{Key: r.Key, Size: r.Size, Meta: r.Meta, Modified: r.Modified, Private: r.Private, Of: r.Of}
	if !r.Deleted {
		it.ID = r.id()
	}
	return it
}

type keyLock struct {
	mu   sync.Mutex
	uses int
}

// lockKey is held while a peer's record of key is dealt with: two sessions
// do not fetch one item twice.
func (c *collection) lockKey(key string) (unlock func()) {
	c.keyMu.Lock()
	l := c.keys[key]
	if l == nil {
		l = &keyLock{}
		c.keys[key] = l
	}
	l.uses++
	c.keyMu.Unlock()
	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		c.keyMu.Lock()
		if l.uses--; l.uses == 0 {
			delete(c.keys, key)
		}
		c.keyMu.Unlock()
	}
}

// settles is held from before the side that lost is put beside until the conflict is
// settled. The caller has lockKey.
func (c *collection) settles(key string) (done func()) {
	end := make(chan struct{})
	c.keyMu.Lock()
	c.apart[key] = end
	c.keyMu.Unlock()
	return func() {
		c.keyMu.Lock()
		delete(c.apart, key)
		c.keyMu.Unlock()
		close(end)
	}
}

// Settled waits for the end of a conflict of the item that is being settled just now. What
// Options.Copy names is there a little before that: an answer to the conflict given then
// would be one more side of it.
func (n *Node) Settled(ctx context.Context, name, key string) error {
	c := n.collection(name)
	if c == nil {
		return n.notShared(name)
	}
	c.keyMu.Lock()
	end := c.apart[key]
	c.keyMu.Unlock()
	if end == nil {
		return nil
	}
	select {
	case <-end:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

const partLife = 7 * 24 * time.Hour // of a download nobody went on with

// ErrInUse: Config.Dir, or a folder shared (package folder), is in use already:
// the program runs twice.
var ErrInUse = errors.New("yggsync: the folder is in use by another Node or program")

// ErrNoLock is told to Config.OnError once, when Config.Dir or a folder shared
// is opened: the disk or the system has no locks, so a second program that
// opens the same would not be stopped (ErrInUse). The app is to see to it.
var ErrNoLock = errors.New("yggsync: no locks here: a second program is not kept out")

var lockFile = disk.Lock // tests have it fail

// Open is the node kept in cfg.Dir (made if need be). One Node at a time
// may have it open (ErrInUse).
func Open(cfg Config) (node *Node, err error) {
	if cfg.Key != nil && len(cfg.Key) != ed25519.PrivateKeySize {
		return nil, errors.New("yggsync: the key is not an Ed25519 private key")
	}
	if cfg.Dir == "" {
		return nil, errors.New("yggsync: Config.Dir is not given")
	}
	if cfg.Dir, err = filepath.Abs(cfg.Dir); err != nil {
		return nil, err
	}
	if cfg.Port == 0 {
		cfg.Port = Port
	}
	if cfg.Keep == 0 {
		cfg.Keep = 30 * 24 * time.Hour
	}
	for _, d := range []string{"index", "tmp", "base"} {
		if err := os.MkdirAll(filepath.Join(cfg.Dir, d), 0o700); err != nil {
			return nil, err
		}
	}
	lock, err := lockFile(filepath.Join(cfg.Dir, "lock"))
	if errors.Is(err, disk.ErrLocked) {
		return nil, fmt.Errorf("%w: %s", ErrInUse, cfg.Dir)
	}
	noLock := errors.Is(err, disk.ErrNoLock)
	if err != nil && !noLock {
		return nil, err
	}
	noLockErr := err
	defer func() {
		if err != nil {
			lock.Close()
		}
	}()
	me, err := loadSelf(cfg.Dir)
	if err != nil {
		return nil, err
	}
	n := &Node{
		lock: lock, cfg: cfg, network: cfg.Network, key: cfg.Key, self: me, now: time.Now, cols: map[string]*collection{}, sessions: map[*Session]bool{},
		budgets: map[string]*budget{},
		devices: map[string]bool{}, wake: make(chan struct{}, 1),
	}
	n.ctx, n.end = context.WithCancel(context.Background())
	for _, d := range me.Devices {
		n.devices[d] = true
	}
	if n.network == nil {
		n.network = system{net.InterfaceAddrs}
	}
	if n.address, err = n.findAddress(); err != nil {
		return nil, err
	}
	delete(n.devices, n.address)
	if n.key == nil {
		if len(me.Key) != ed25519.SeedSize {
			if used(cfg.Dir) {
				return nil, fmt.Errorf("%w: %s", ErrKeyLost, cfg.Dir)
			}
			_, k, err := ed25519.GenerateKey(nil)
			if err != nil {
				return nil, err
			}
			n.self.Key = k.Seed()
		}
		n.key = ed25519.NewKeyFromSeed(n.self.Key)
	}
	n.self.Address = n.address
	if AddressOf(n.public()) != n.address { // told of with what it signed
		if err := n.learn(n.address, n.public()); err != nil {
			return nil, err
		}
	}
	if err := n.saveLocked(); err != nil {
		return nil, err
	}
	var damage error
	n.journal, damage, err = openJournal(filepath.Join(cfg.Dir, "journal.jsonl"), n.key)
	if err != nil {
		return nil, err
	}
	if noLock && cfg.OnError != nil {
		cfg.OnError("", "", fmt.Errorf("%w: %s: %w", ErrNoLock, cfg.Dir, noLockErr))
	}
	if damage != nil && cfg.OnError != nil {
		cfg.OnError("", "", damage)
	}
	if n.self.Lost && cfg.OnError != nil {
		cfg.OnError("", "", errLost)
	}
	n.dropParts()
	return n, nil
}

// dropParts clears away the downloads nobody went on with.
func (n *Node) dropParts() {
	parts, _ := os.ReadDir(filepath.Join(n.cfg.Dir, "tmp"))
	for _, p := range parts {
		if i, err := p.Info(); err == nil && time.Since(i.ModTime()) > partLife {
			_ = os.Remove(filepath.Join(n.cfg.Dir, "tmp", p.Name()))
		}
	}
}

// findAddress is this device's address: what the app says, what the network
// says, and while there is none of it, what it was the last time.
func (n *Node) findAddress() (string, error) {
	if n.cfg.Address != "" {
		a, ok := parse(n.cfg.Address)
		if !ok {
			return "", fmt.Errorf("yggsync: %q is not a Yggdrasil address", n.cfg.Address)
		}
		return a, nil
	}
	var a string
	var err error
	if s, ok := n.network.(system); ok {
		a, err = s.address()
	} else {
		a, err = addressOn(n.network, n.cfg.Port)
	}
	if err != nil && n.self.Address != "" {
		return n.self.Address, nil
	}
	return a, err
}

func (n *Node) public() ed25519.PublicKey { return n.key.Public().(ed25519.PublicKey) }

// Address is this device's Yggdrasil address: what the others Add.
func (n *Node) Address() string { return n.address }

// Dir is Config.Dir, from the root.
func (n *Node) Dir() string { return n.cfg.Dir }

// Close ends the sessions and closes the indexes. An error may be of the list
// of the devices, that could not be written down since: one taken out (Remove)
// is there again after the next Open. When it returns no source is used any
// more, and nothing of Config.Dir: what is asked of the node after it changes
// nothing (ErrClosed). Called again, or by two at a time, it waits for that same
// end, and gives the same error. It is not to be called from a source's own
// methods, nor from Config's.
func (n *Node) Close() error {
	n.closing.Do(func() { n.closeErr = n.close() })
	return n.closeErr
}

func (n *Node) close() error {
	n.mu.Lock()
	ss := slices.Collect(maps.Keys(n.sessions))
	cols := slices.Collect(maps.Values(n.cols))
	n.closed = true
	n.mu.Unlock()
	n.end()
	n.inDir.Wait()
	for _, c := range cols {
		c.uses.stop()
	}
	for _, s := range ss {
		s.Close()
		<-s.done
	}
	var err error
	for _, c := range cols {
		err = errors.Join(err, c.finish())
	}
	n.mu.Lock()
	if n.unsaved {
		err = errors.Join(err, n.writeLocked())
	}
	n.mu.Unlock()
	err = errors.Join(err, n.journal.close())
	_ = n.lock.Close() // of a file nothing was written to
	return err
}

// Within runs f, for a package that keeps files of its own in Config.Dir: Close waits
// for its end. After Close f is not run (ErrClosed).
func (n *Node) Within(f func() error) error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return ErrClosed
	}
	n.inDir.Add(1)
	n.mu.Unlock()
	defer n.inDir.Done()
	return f()
}

// Share adds a collection: the devices that share one of that name keep it
// the same. Scan it to have what is there already seen.
func (n *Node) Share(name string, src Source, opts Options) error {
	if name == "" {
		return errors.New("yggsync: a collection with no name")
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("yggsync: the name %q is not UTF-8", name)
	}
	c, wrong, err := n.share(name, src, opts)
	if wrong != nil {
		n.failed(c, "", wrong)
	}
	return err
}

// share is Share; wrong is to be told of, and stops nothing: the journal has not
// what it should have, or a file nobody needs could not be deleted.
func (n *Node) share(name string, src Source, opts Options) (c *collection, wrong, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, nil, ErrClosed
	}
	if n.cols[name] != nil {
		return nil, nil, fmt.Errorf("yggsync: %q is shared already", name)
	}
	dir := short(name)
	file := n.indexPath(name)
	if err := n.markForgottenLocked(name, false); err != nil {
		return nil, nil, err
	}
	if opts.Anew {
		if err := ignore(os.Remove(file), fs.ErrNotExist); err != nil {
			return nil, nil, err
		}
	}
	idx, err := openIndex(file, n.address)
	if err != nil {
		return nil, nil, err
	}
	if f, ok := src.(Flusher); ok {
		idx.before = f.Flush
	}
	if idx.fresh { // the journal's entries are of the numbers before
		wrong = n.clear("base", name) // nobody knows what of by now
		idx.seq = max(idx.seq, n.journal.seq(name))
		if err := idx.rewrite(); err != nil {
			return nil, nil, err
		}
	}
	c = &collection{name: name, dir: dir, src: src, opts: opts, idx: idx, keys: map[string]*keyLock{}, apart: map[string]chan struct{}{}, turns: map[string]*turns{}, uses: newUses()}
	c.tell = func(key string, err error) { n.failed(c, key, err) }
	c.finish = sync.OnceValue(func() error {
		c.uses.stop()
		err := errors.Join(c.close(), n.journal.flush())
		n.mu.Lock()
		defer n.mu.Unlock()
		delete(n.cols, name) // until now nobody shares it anew: the index is one
		return err
	})
	n.cols[name] = c
	if own := idx.seen[n.address]; own.Entry > 0 {
		if err := n.journal.has(own.Entry, own.Hash); err != nil {
			c.reminded = true
			wrong = errors.Join(wrong, err)
		}
	}
	return c, wrong, nil
}

// clear deletes the files of a collection in a folder of the node's own.
func (n *Node) clear(in, name string) error {
	in = filepath.Join(n.cfg.Dir, in)
	files, err := os.ReadDir(in) // not a pattern: Config.Dir may have any name
	errs := []error{ignore(err, fs.ErrNotExist)}
	for _, f := range files {
		if strings.HasPrefix(f.Name(), short(name)+"-") {
			errs = append(errs, ignore(os.Remove(filepath.Join(in, f.Name())), fs.ErrNotExist))
		}
	}
	return errors.Join(errs...)
}

// Unshare ends the sharing of a collection on this device. When it returns,
// the source is not used any more; what is there stays. Shared again, it goes
// on from there. It waits for what is being done with the source, so it is not
// to be called from the source's own methods, nor from Config's. For good:
// Forget.
func (n *Node) Unshare(name string) error { return n.Unsharer(name)() }

// Unsharer is Unshare of the collection as it is shared now, for a package with
// a source of its own: it ends that sharing alone, once. Called again, or after
// Close, it gives the same error; one shared since under the same name stays.
func (n *Node) Unsharer(name string) func() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if c := n.cols[name]; c != nil {
		return c.finish
	}
	return func() error { return n.notShared(name) }
}

// close ends the collection, when nothing uses its source.
func (c *collection) close() error {
	<-c.uses.idle
	c.mu.Lock()
	defer c.unlock()
	c.endLocked()
	return c.idx.close()
}

// Waiting reports whether the collection's source is not there now
// (ErrAway). Nothing is sent, taken or deleted until a Scan finds it again.
func (n *Node) Waiting(name string) bool {
	c := n.collection(name)
	return c != nil && c.away.Load()
}

// short is a name fit for a file of any system.
func short(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:12])
}

// collection is nil for one not shared, or that is ending.
func (n *Node) collection(name string) *collection {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := n.cols[name]
	if c == nil || c.uses.ended() {
		return nil
	}
	return c
}

// Shared is nil while a collection of that name is shared, and ErrClosed after Close.
func (n *Node) Shared(name string) error {
	if n.collection(name) == nil {
		return n.notShared(name)
	}
	return nil
}

func (n *Node) notShared(name string) error {
	if n.ctx.Err() != nil {
		return ErrClosed
	}
	return fmt.Errorf("yggsync: %q is not shared", name)
}

func (n *Node) names() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for name, c := range n.cols {
		if !c.uses.ended() {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// failed tells Config.OnError. No lock is held: see failedLocked.
func (n *Node) failed(c *collection, key string, err error) { n.Failed(c.name, key, err) }

// Failed tells Config.OnError, for a package with a source of its own: of what
// the source came upon by itself.
func (n *Node) Failed(collection, key string, err error) {
	if n.cfg.OnError != nil {
		n.cfg.OnError(collection, key, err)
	}
}

// Scan looks through the collection for what was changed in it, and tells
// the devices in touch.
func (n *Node) Scan(ctx context.Context, name string) (err error) {
	c := n.collection(name)
	if c == nil {
		return n.notShared(name)
	}
	ctx, done, err := c.uses.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer func() { err = c.uses.orClosed(err) }()
	items, err := n.list(ctx, c)
	if errors.Is(err, ErrAway) {
		c.away.Store(true)
		return err
	}
	if err != nil {
		if ctx.Err() == nil {
			n.failed(c, "", err)
		}
		return err
	}
	back := c.away.Swap(false)
	there := make(map[string]string, len(items))
	for _, it := range items {
		there[it.Key] = it.Stamp
	}
	var look []string // listed or known, and not as known
	c.mu.Lock()
	for k, s := range there {
		if e := c.idx.entries[k]; e == nil || e.Deleted || e.Ignored || e.Stamp != s || unsettled(s) {
			look = append(look, k)
		}
	}
	for k, e := range c.idx.entries {
		if _, ok := there[k]; !ok && !e.Deleted {
			look = append(look, k)
		}
	}
	for k := range c.idx.unread {
		if _, ok := there[k]; !ok {
			c.idx.read(k) // gone: one made from now on is new
		}
	}
	var lacks []string
	for k, why := range c.idx.lacks {
		if why == lackIgnored {
			lacks = append(lacks, k)
		}
	}
	c.unlock()
	slices.Sort(look)
	err = n.look(ctx, c, look, false)
	c.mu.Lock()
	if !c.idx.looked && ctx.Err() == nil && !errors.Is(err, ErrAway) && !c.closed && !c.away.Load() {
		c.idx.looked = true
		c.idx.add(line{Looked: true})
		err = errors.Join(err, c.idx.flush())
	}
	c.unlock()
	if n.wanted(c, lacks) || back {
		n.mu.Lock()
		for s := range n.sessions {
			s.pullSoon()
		}
		n.mu.Unlock()
	}
	if back {
		n.tell(c)
	}
	return err
}

// list is the source's List. If it has lost what was known here, that is forgotten first,
// and the collection is as one that was away.
func (n *Node) list(ctx context.Context, c *collection) ([]Item, error) {
	c.mu.Lock()
	epoch := c.idx.epoch
	c.unlock()
	items, err := c.src.List(ctx)
	if !errors.Is(err, ErrLost) {
		return items, err
	}
	c.away.Store(true)
	c.mu.Lock()
	err = nil
	if c.closed {
		err = errClosed
	} else if c.idx.epoch == epoch { // else another Scan did it, and some of it may be back
		c.idx.lose()
		if err := n.clear("base", c.name); err != nil { // files nobody needs
			c.failedLocked("", err)
		}
		err = c.idx.flush()
	}
	c.unlock()
	if err != nil {
		return nil, err
	}
	return c.src.List(ctx)
}

// wanted looks whether the items ignored until now still are; if not, the
// others' indexes are to be read again for them.
func (n *Node) wanted(c *collection, lacks []string) bool {
	found := false
	for _, k := range lacks {
		_, err := c.src.Stat(k)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			continue
		}
		c.mu.Lock()
		c.idx.lack(k, "")
		found = true
		c.unlock()
	}
	if found {
		c.mu.Lock()
		defer c.unlock()
		c.idx.readAnew()
		if err := c.idx.flush(); err != nil && !c.closed {
			c.failedLocked("", err)
		}
	}
	return found
}

// Changed looks at these items alone: a watcher told of them.
func (n *Node) Changed(ctx context.Context, name string, keys ...string) error {
	c := n.collection(name)
	if c == nil {
		return n.notShared(name)
	}
	ctx, done, err := c.uses.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	return c.uses.orClosed(n.look(ctx, c, keys, true))
}

// Answered is Changed of an item put in place as the answer to a conflict: it is the item as
// it was put (Key, Stamp), of are the two contents it was made of (Item.ID). With one
// of these, or with another answer to the same two, it is in no conflict on any device. One
// changed since is a change as any.
func (n *Node) Answered(ctx context.Context, name string, it Item, of [2]string) error {
	c := n.collection(name)
	if c == nil {
		return n.notShared(name)
	}
	ctx, done, err := c.uses.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	slices.Sort(of[:]) // the same on every device
	c.mu.Lock()
	before := c.idx.seq
	err = n.lookNowLocked(ctx, c, it.Key, nil)
	if e := c.idx.entries[it.Key]; err == nil && !c.closed && e != nil && !e.Deleted && e.Of != of &&
		strings.TrimSuffix(e.Stamp, Unsettled) == strings.TrimSuffix(it.Stamp, Unsettled) {
		c.idx.goesOn(e.Version)
		r := Record{Key: e.Key, Size: e.Size, Meta: e.Meta, Modified: e.Modified, Private: e.Private, Blocks: e.Blocks, Of: of}
		r.Version = e.Version.bump(c.idx.writer, n.now())
		err = n.setLocked(c, entry{Record: r, Stamp: e.Stamp, Own: true}, nil)
	}
	if !c.closed {
		err = errors.Join(err, n.journal.flush(), c.idx.flush())
	}
	news := c.idx.seq != before
	c.unlock()
	if news {
		n.tell(c)
	}
	return c.uses.orClosed(err)
}

// Flush puts what is known of a collection on the disk. An error: it is not there, or the
// collection is not shared (ErrClosed: nor is any other).
func (n *Node) Flush(name string) error { return n.Changed(context.Background(), name) }

// look looks at these; told: something said that they were changed.
func (n *Node) look(ctx context.Context, c *collection, keys []string, told bool) error {
	var errs []error
	c.mu.Lock()
	before := c.idx.seq
	for _, k := range keys {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		err := n.lookLocked(ctx, c, k, told)
		if err != nil && ctx.Err() != nil || errors.Is(err, errClosed) || errors.Is(err, ErrAway) {
			errs = append(errs, err)
			break
		}
		if err != nil && !told && !c.idx.looked && c.idx.entries[k] == nil {
			c.idx.notRead(k)
		}
		if ignore(ignore(err, ErrIgnored), errWaits) != nil {
			errs = append(errs, fmt.Errorf("%s: %w", k, err))
			c.failedLocked(k, err)
		}
		c.unlock() // the others' turn: a big item takes long
		c.mu.Lock()
	}
	if !c.closed {
		errs = append(errs, n.journal.flush(), c.idx.flush())
	}
	news := c.idx.seq != before
	c.unlock()
	if news {
		n.tell(c)
	}
	return errors.Join(errs...)
}

// lookLocked brings the index up to what the source has of key. An item
// being written just now stays as it was: its writer's end is a change too.
// errWaits: what was changed is not to be told of yet (ErrLoop). c.mu is let go of
// as a long item is read: what was known before of any entry may be so no more.
func (n *Node) lookLocked(ctx context.Context, c *collection, key string, told bool) error {
	return n.lookWithLocked(ctx, c, key, told, nil)
}

// lookWithLocked is lookLocked; was, if any, is what is known already of the bytes.
func (n *Node) lookWithLocked(ctx context.Context, c *collection, key string, told bool, was *hashed) error {
	for reads := 0; ; reads++ {
		err := n.lookOnceLocked(ctx, c, key, told, was)
		if err != errLong {
			return err
		}
		if reads == 3 { // another one each time
			return nil
		}
		c.mu.Unlock() // what is to be told of (notes) waits for the caller's unlock
		was = c.hash(ctx, key)
		c.mu.Lock()
	}
}

// hashed are the hashes of an item's bytes, as it was with that stamp.
type hashed struct {
	stamp  string
	blocks []byte
	err    error
}

// errLong: the item is to be read (hash) with c.mu let go of.
var errLong = errors.New("yggsync: a long item")

// hash reads an item, nil if there is none to be read. No lock is held.
func (c *collection) hash(ctx context.Context, key string) *hashed {
	it, err := c.src.Stat(key)
	if err != nil {
		return nil
	}
	h := &hashed{stamp: it.Stamp}
	f, err := c.src.Open(key)
	if err != nil {
		h.err = err
		return h
	}
	defer f.Close()
	h.blocks, h.err = hashBlocks(disk.Until(ctx, sectionOf(f, it.Size)), it.Size)
	return h
}

func (n *Node) lookOnceLocked(ctx context.Context, c *collection, key string, told bool, was *hashed) error {
	if c.closed {
		return errClosed
	}
	e := c.idx.entries[key]
	it, err := c.src.Stat(key)
	if errors.Is(err, ErrAway) {
		c.away.Store(true)
		return err
	}
	if errors.Is(err, ErrIgnored) {
		if e != nil && !e.Deleted && !e.Ignored {
			same := *e
			same.Ignored = true
			c.idx.set(same, false)
			c.idx.lack(key, lackIgnored)
		}
		return err
	}
	if errors.Is(err, fs.ErrNotExist) {
		if e == nil || e.Deleted {
			c.idx.read(key) // one made from now on is new
			return nil
		}
		if e.Ignored { // when it went, and whether for all, nobody saw
			c.idx.drop(key)
			c.idx.readAnew()
			return nil
		}
		if c.waitsLocked(e, "") || n.loopsLocked(c, e, "", "") {
			return errWaits
		}
		c.idx.goesOn(e.Version)
		return n.setLocked(c, entry{Own: true, Record: Record{
			Key: key, Version: e.Version.bump(c.idx.writer, n.now()), Deleted: true, Modified: n.now().UnixMilli(),
		}}, nil)
	}
	if err != nil {
		return err
	}
	if e != nil && !e.Deleted && e.Stamp == it.Stamp && !unsettled(it.Stamp) {
		if e.Ignored {
			same := *e
			same.Ignored = false
			c.idx.set(same, true)
		}
		return nil
	}
	if e != nil && !unsettled(it.Stamp) && c.waitsLocked(e, it.Stamp) {
		return errWaits
	}
	if only, ok := strings.CutPrefix(it.Meta, SameMeta); ok {
		if it.Meta = ""; e != nil && (only == "" || only == e.Meta) {
			it.Meta = e.Meta
		}
	}
	if err := checkItem(it); err != nil {
		return err
	}
	known := was != nil && was.stamp == it.Stamp
	if it.Size > memMax && !known {
		return errLong
	}
	var blocks []byte
	f, err := c.src.Open(key)
	if err == nil {
		defer f.Close()
		if known {
			blocks, err = was.blocks, was.err
		} else {
			blocks, err = hashBlocks(disk.Until(ctx, sectionOf(f, it.Size)), it.Size)
		}
	}
	if ctx.Err() != nil {
		return c.uses.orClosed(ctx.Err())
	}
	if !errors.Is(err, ErrAway) {
		// It may have been changed under our eyes, or be gone: Open alone does
		// not say so.
		again, err2 := c.src.Stat(key)
		switch {
		case errors.Is(err2, fs.ErrNotExist):
			if e == nil {
				c.idx.read(key) // as above
			}
			return nil
		case err2 == nil && again.Stamp != it.Stamp:
			return nil
		case err2 != nil:
			err = err2
		}
	}
	if err != nil {
		if errors.Is(err, ErrAway) {
			c.away.Store(true)
		}
		return err
	}
	r := Record{Key: key, Size: it.Size, Meta: it.Meta, Modified: it.Modified, Private: it.Private, Blocks: blocks}
	if e != nil {
		c.idx.goesOn(e.Version)
	}
	writer := c.idx.writer
	if r.Modified == 0 {
		r.Modified = n.now().UnixMilli()
		if e == nil && !told && (!c.idx.looked || c.idx.unread[key]) { // it may have been so for years
			writer += found
		}
	}
	if e != nil && e.id() == r.id() { // only touched
		if t := c.turns[key]; t != nil && t.wait != nil { // changed back
			c.stillLocked(key)
		}
		same := *e
		same.Stamp, same.Ignored, same.Private = it.Stamp, false, it.Private
		if e.Ignored || same.Stamp != e.Stamp || same.Private != e.Private {
			c.idx.set(same, e.Ignored)
		}
		return nil
	}
	if e != nil {
		if n.loopsLocked(c, e, r.id(), it.Stamp) {
			return errWaits
		}
		r.Version = e.Version
	}
	r.Version = r.Version.bump(writer, n.now())
	return n.setLocked(c, entry{Record: r, Stamp: it.Stamp, Own: true}, f)
}

// setLocked makes e its key's entry, keeping what a merge may need. from is
// e's bytes (nil: none are kept).
func (n *Node) setLocked(c *collection, e entry, from Content) error {
	if c.opts.Merge != nil {
		if !c.merges(&e.Record) {
			from = nil
		}
		n.keepPast(c, &e, from)
	}
	ev := Event{At: n.now().UnixMilli(), What: EventChanged, Peer: e.from, Seq: c.idx.seq + 1}
	if e.from != "" {
		ev.What = EventTaken
	}
	if e.Sig == nil {
		if e.from != "" {
			ev.What = EventSettled
		}
		e.By, e.Signer = n.address, n.public()
		e.Sig = ed25519.Sign(n.key, e.change(c.name).message())
	}
	ev.Told = !n.met(e.By, e.Signer)
	ev.Change, e.Marked = *e.change(c.name), ev.At
	// The item is as it is by now: a journal that cannot be written is told
	// of, and the sync goes on.
	if err := n.journal.add(ev); err != nil {
		c.failedLocked(e.Key, fmt.Errorf("the journal: %w", err))
	}
	c.idx.set(e, true)
	return nil
}

var errWaits = errors.New("yggsync: the change waits")

// lookNowLocked is lookWithLocked, and nothing waits.
func (n *Node) lookNowLocked(ctx context.Context, c *collection, key string, was *hashed) error {
	err := n.lookWithLocked(ctx, c, key, false, was)
	if errors.Is(err, errWaits) {
		c.goLocked(key)
		err = n.lookWithLocked(ctx, c, key, false, was)
	}
	return err
}

func ignore(err, what error) error {
	if errors.Is(err, what) {
		return nil
	}
	return err
}

// Item is an item as last seen.
func (n *Node) Item(name, key string) (Item, bool) {
	c := n.collection(name)
	if c == nil {
		return Item{}, false
	}
	c.mu.Lock()
	defer c.unlock()
	e := c.idx.entries[key]
	if e == nil || e.Deleted || e.Ignored {
		return Item{}, false
	}
	it := e.item()
	it.Stamp = e.Stamp
	return it, true
}

// Items is what the collection holds, as last seen, by key.
func (n *Node) Items(name string) []Item {
	c := n.collection(name)
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.unlock()
	var out []Item
	for _, e := range c.idx.entries {
		if !e.Deleted && !e.Ignored {
			it := e.item()
			it.Stamp = e.Stamp
			out = append(out, it)
		}
	}
	slices.SortFunc(out, func(a, b Item) int { return cmp.Compare(a.Key, b.Key) })
	return out
}
