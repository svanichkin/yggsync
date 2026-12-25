package folder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/svanichkin/yggsync"
)

// Attributes that are the same thing on systems that have it.
const (
	attrHidden = "hidden"
	attrLocked = "locked" // "read-only" on Windows
	// attrPrivate: only its owner may read it or look into it. Where it is taken
	// away from a file on one device, it stays on the others: no device opens to
	// the users of another what was closed there.
	attrPrivate = "private"
)

const maxAttrs = 16 << 20 // of one file: as much as the core merges

// held is an attribute this system, or this disk, does not keep; or one the
// system changed as it was written: Has and Seen are what is there instead. Not:
// it is there, and the record has none: for this device alone.
type held struct {
	Value []byte `json:"value"`
	Has   bool   `json:"has,omitempty"`
	Seen  []byte `json:"seen,omitempty"`
	Not   bool   `json:"not,omitempty"`
	// Tried: it was written, and did not stay. One that was not is of a system, or
	// of Options.Attrs, that did not take it then (fit).
	Tried bool `json:"tried,omitempty"`
}

type cachedAttrs struct {
	stamp string
	all   map[string][]byte
}

// attrs is a collection of its own: of each file and folder that has any, its
// attributes. So a tag set on one device and a text changed on another are no
// conflict, and a tag of a large file goes over alone.
type attrs struct{ f *Folder }

func encode(all map[string][]byte) []byte {
	b, _ := json.Marshal(all) // the names are sorted: the same on every device
	return b
}

func decode(b []byte) (map[string][]byte, error) {
	var all map[string][]byte
	if err := json.Unmarshal(b, &all); err != nil {
		return nil, fmt.Errorf("%w: attributes: %w", yggsync.ErrRefused, err)
	}
	if all == nil { // "null"
		all = map[string][]byte{}
	}
	for k, v := range all {
		if v == nil {
			all[k] = []byte{}
		}
	}
	return all, nil
}

// mergeAttrs settles each attribute by itself.
func mergeAttrs(_ string, base, earlier, later []byte) ([]byte, error) {
	a, err := decode(earlier)
	if err != nil {
		return nil, yggsync.ErrUnmerged
	}
	b, err := decode(later)
	if err != nil {
		return nil, yggsync.ErrUnmerged
	}
	o := map[string][]byte{}
	if base != nil {
		if o, err = decode(base); err != nil {
			o = map[string][]byte{}
		}
	}
	same := func(x, y map[string][]byte, k string) bool {
		v, ok := x[k]
		w, ok2 := y[k]
		return ok == ok2 && bytes.Equal(v, w)
	}
	out := map[string][]byte{}
	for _, side := range []map[string][]byte{a, b} {
		for k := range side {
			from := b // both changed it: the later one; so too if nobody did
			if same(b, o, k) && !same(a, o, k) {
				from = a
			}
			if v, ok := from[k]; ok {
				out[k] = v
			}
		}
	}
	return encode(out), nil
}

// ours is whether the attribute can be put on a file here.
func (f *Folder) ours(name string) bool {
	if name == attrPrivate && f.noExec { // nor does the disk keep this
		return false
	}
	return (f.opts.Attrs == nil || f.opts.Attrs(name)) && systemHolds(name)
}

// native is what the file has. f.mu is held.
func (f *Folder) native(r *os.Root, key string, fi fs.FileInfo) (map[string][]byte, error) {
	s := realStamp(fi)
	if c, ok := f.attrsAt[key]; ok && f.attrsShow && c.stamp == s && !fi.IsDir() {
		return c.all, nil
	}
	if recent(fi) {
		s = "" // read again the next time
	}
	h, err := r.Open(f.at(key))
	if err != nil {
		return nil, f.lost(r, key, err)
	}
	defer h.Close()
	all, err := readAttrs(h)
	if err != nil {
		return nil, err
	}
	for k := range all {
		if !f.ours(k) {
			delete(all, k)
		}
	}
	f.attrsAt[key] = cachedAttrs{s, all}
	return all, nil
}

// all is what the file has, with what is held for it. f.mu is held.
func (f *Folder) all(key string, native map[string][]byte) map[string][]byte {
	if f.unsure && !f.sure[key] {
		f.sure[key] = true
		_, has := native[attrPrivate]
		if _, ok := f.state.Held[key][attrPrivate]; has && !ok {
			f.hold(key, attrPrivate, held{Not: true, Has: true})
		}
	}
	out := map[string][]byte{}
	for k, v := range native {
		out[k] = v
	}
	for k, h := range f.state.Held[key] {
		v, has := native[k]
		if h.Not {
			if delete(out, k); !has {
				f.drop(key, k) // opened here since
			}
			continue
		}
		if f.ours(k) && (has != h.Has || !bytes.Equal(v, h.Seen)) {
			f.drop(key, k) // changed here since
			continue
		}
		out[k] = h.Value
	}
	return out
}

// fit puts on the files what was held for them, and can be put on them by now:
// the version before, or Options.Attrs, did not take it. Once in an opening.
func (f *Folder) fit() (news bool, err error) {
	r, err := f.open()
	if err != nil {
		return false, err
	}
	defer r.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fitted {
		return false, nil
	}
	f.fitted = true
	var errs []error
	for _, key := range slices.Sorted(maps.Keys(f.state.Held)) {
		was := maps.Clone(f.state.Held[key])
		due := false
		for k, h := range was {
			due = due || f.ours(k) && !h.Not && !h.Has && !h.Tried
		}
		if !due || f.state.Early[key] || f.skipped(key, false) || f.isDouble(r, key) {
			continue
		}
		fi, err := f.lstat(r, key)
		if err != nil {
			continue // gone, or it is told of by the Scan
		}
		native, err := f.native(r, key, fi)
		if err == nil {
			err = f.apply(r, key, fi, f.all(key, native))
			news = true
		}
		if err != nil {
			f.state.Held[key], f.fitted = was, false // the next time
			errs = append(errs, fmt.Errorf("%s: its attributes: %w", key, err))
		}
	}
	return news, errors.Join(errs...)
}

func (f *Folder) drop(key, name string) {
	delete(f.state.Held[key], name)
	if len(f.state.Held[key]) == 0 {
		delete(f.state.Held, key)
	}
	f.dirty = true
}

func (f *Folder) hold(key, name string, h held) {
	if f.state.Held[key] == nil {
		f.state.Held[key] = map[string]held{}
	}
	f.state.Held[key][name] = h
	f.dirty = true
}

// attrsOf is the record of the key's attributes, nil when it has none. f.mu is
// held.
func (f *Folder) attrsOf(r *os.Root, key string, fi fs.FileInfo) ([]byte, error) {
	native, err := f.native(r, key, fi)
	if err != nil {
		return nil, err
	}
	all := f.all(key, native)
	if len(all) == 0 && !f.state.None[key] {
		return nil, nil
	}
	b := encode(all)
	if len(b) > maxAttrs {
		return nil, fmt.Errorf("%w: %d MB of attributes", yggsync.ErrRefused, len(b)>>20)
	}
	return b, nil
}

// get is what is there for the key: fs.ErrNotExist for none.
func (a attrs) get(r *os.Root, key string) ([]byte, fs.FileInfo, error) {
	f := a.f
	fi, err := f.lstat(r, key)
	if err == nil && f.isDouble(r, key) {
		return nil, nil, yggsync.ErrIgnored
	}
	if errors.Is(err, fs.ErrNotExist) {
		if !f.state.Early[key] {
			// What is held for it stays: it may have another name (follow).
			return nil, nil, fs.ErrNotExist
		}
		return encode(f.all(key, nil)), nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if f.skipped(key, fi.IsDir()) {
		return nil, nil, yggsync.ErrIgnored
	}
	b, err := f.attrsOf(r, key, fi)
	if err == nil && b == nil {
		err = fs.ErrNotExist
	}
	return b, fi, err
}

func attrsItem(key string, b []byte, fi fs.FileInfo) yggsync.Item {
	h := sha256.Sum256(b)
	it := yggsync.Item{Key: key, Size: int64(len(b)), Stamp: hex.EncodeToString(h[:])}
	if fi != nil {
		if at := changedAt(fi); !at.Equal(fi.ModTime()) { // the time of a change of content says nothing
			it.Modified = at.UnixMilli()
		}
	}
	return it
}

// open is Folder.open, once what is held for the files is known (shareAttrs).
func (a attrs) open() (*os.Root, error) {
	r, err := a.f.open()
	if err == nil && a.f.stateLost.Load() {
		r.Close()
		return nil, fmt.Errorf("%w: its attributes are to be asked of the others", yggsync.ErrAway)
	}
	return r, err
}

func (a attrs) check(key string) error {
	if !allowed(key) || hidden(key) {
		return yggsync.ErrRefused
	}
	if a.f.skipped(key, false) {
		return yggsync.ErrIgnored
	}
	return nil
}

func (a attrs) look(key string) ([]byte, yggsync.Item, error) {
	if err := a.check(key); err != nil {
		return nil, yggsync.Item{}, err
	}
	r, err := a.open()
	if err != nil {
		return nil, yggsync.Item{}, err
	}
	defer r.Close()
	a.f.mu.Lock()
	defer a.f.mu.Unlock()
	b, fi, err := a.get(r, key)
	if err != nil {
		return nil, yggsync.Item{}, err
	}
	return b, attrsItem(key, b, fi), nil
}

func (a attrs) Stat(key string) (yggsync.Item, error) {
	_, it, err := a.look(key)
	return it, err
}

type inMemory struct{ *bytes.Reader }

func (inMemory) Close() error { return nil }

func (a attrs) Open(key string) (yggsync.Content, error) {
	b, _, err := a.look(key)
	if err != nil {
		return nil, err
	}
	return inMemory{bytes.NewReader(b)}, nil
}

func (a attrs) List(ctx context.Context) ([]yggsync.Item, error) {
	t, err := a.f.tree(ctx)
	if err != nil {
		return nil, err
	}
	r, err := a.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	a.f.follow(t)
	var out []yggsync.Item
	add := func(k string, fi fs.FileInfo) {
		a.f.mu.Lock()
		defer a.f.mu.Unlock()
		if fi == nil {
			out = append(out, attrsItem(k, encode(a.f.all(k, nil)), nil))
			return
		}
		b, err := a.f.attrsOf(r, k, fi)
		switch {
		case err != nil:
			if f := a.f; f.unsure && !f.sure[k] && fi.Mode()&0o077 == 0 && f.ours(attrPrivate) && f.state.Held[k] == nil {
				f.hold(k, attrPrivate, held{Not: true, Has: true}) // not known now, it is not to be told of later
			}
			out = append(out, yggsync.Item{Key: k}) // the core looks, and is told
		case b != nil:
			out = append(out, attrsItem(k, b, fi))
		}
	}
	for _, k := range t.keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !hidden(k) {
			add(k, t.info[k])
		}
	}
	a.f.mu.Lock()
	var early []string
	for k := range a.f.state.Early {
		if t.info[k] == nil {
			early = append(early, k)
		}
	}
	a.f.mu.Unlock()
	for _, k := range early {
		add(k, nil)
	}
	if err := a.f.here(r); err != nil {
		return nil, err
	}
	a.f.mu.Lock()
	defer a.f.mu.Unlock()
	if !a.f.state.Private {
		a.f.state.Private, a.f.dirty = true, true
	}
	a.f.unsure = false
	clear(a.f.sure)
	return out, nil
}

// sameFile is another for any other file, and the same after a new name.
func sameFile(fi fs.FileInfo) string {
	if fi.IsDir() {
		return "dir-" + systemID(fi)
	}
	return fmt.Sprint(fi.ModTime().UnixNano(), "-", fi.Size(), "-", systemID(fi))
}

// follow has what is held for a file go with it to its new name, and forgets
// that of files there are no more.
func (f *Folder) follow(t *tree) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var gone []string
	for k := range f.state.Held {
		if fi := t.info[k]; fi == nil {
			if !f.state.Early[k] {
				gone = append(gone, k)
			}
		} else if id := sameFile(fi); f.state.Files[k] != id {
			f.state.Files[k] = id
			f.dirty = true
		}
	}
	for k := range f.state.None {
		if t.info[k] == nil {
			delete(f.state.None, k)
			f.dirty = true
		}
	}
	for k := range f.attrsAt {
		if t.info[k] == nil {
			delete(f.attrsAt, k)
		}
	}
	if len(gone) > 0 {
		now := map[string]string{}
		for k, fi := range t.info {
			if f.state.Held[k] == nil && !hidden(k) {
				now[sameFile(fi)] = k
			}
		}
		for _, k := range gone {
			id := f.state.Files[k]
			if to := now[id]; id != "" && to != "" {
				f.state.Held[to], f.state.Files[to] = f.state.Held[k], id
				delete(now, id)
			}
			delete(f.state.Held, k)
		}
		f.dirty = true
	}
	for k := range f.state.Files {
		if f.state.Held[k] == nil {
			delete(f.state.Files, k)
			f.dirty = true
		}
	}
}

func (a attrs) Flush() error { return a.f.flush() }

func (a attrs) Put(it yggsync.Item, from io.Reader, old string) (yggsync.Item, error) {
	if err := a.check(it.Key); err != nil {
		return yggsync.Item{}, err
	}
	b, err := io.ReadAll(from)
	if err != nil {
		return yggsync.Item{}, err
	}
	all, err := decode(b)
	if err != nil {
		return yggsync.Item{}, err
	}
	return a.set(it.Key, all, old)
}

func (a attrs) Remove(key, old string) error {
	if err := a.check(key); err != nil {
		return err
	}
	_, err := a.set(key, nil, old)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func (a attrs) set(key string, all map[string][]byte, old string) (yggsync.Item, error) {
	f := a.f
	r, err := a.open()
	if err != nil {
		return yggsync.Item{}, err
	}
	defer r.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	b, fi, err := a.get(r, key)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return yggsync.Item{}, err
	}
	was := ""
	if err == nil {
		was = attrsItem(key, b, fi).Stamp
	}
	if was != old {
		return yggsync.Item{}, yggsync.ErrChanged
	}
	if fi == nil {
		fi, err = f.lstat(r, key)
	}
	if fi != nil {
		err = f.apply(r, key, fi, all)
	} else if errors.Is(err, fs.ErrNotExist) || err == nil { // they are to wait for the file
		delete(f.state.Held, key)
		delete(f.state.Early, key)
		for k, v := range all {
			f.hold(key, k, held{Value: v})
		}
		if all != nil {
			f.state.Early[key] = true
		}
		f.dirty, err = true, nil
	}
	if err != nil {
		return yggsync.Item{}, err
	}
	if b, fi, err = a.get(r, key); err != nil {
		return yggsync.Item{}, err
	}
	return attrsItem(key, b, fi), nil
}

// apply has the file have these attributes and no others (nil: nor a record of
// them); what cannot be put on it is held. f.mu is held.
func (f *Folder) apply(r *os.Root, key string, fi fs.FileInfo, all map[string][]byte) error {
	p := f.at(key)
	before := f.item(key, fi).Stamp
	native, err := f.native(r, key, fi)
	if err != nil {
		return err
	}
	if _, ok := native[attrLocked]; ok {
		unlock(r, p)
	}
	h, err := r.Open(p)
	if err != nil {
		return err
	}
	defer h.Close()
	delete(f.state.Held, key)
	delete(f.state.Early, key)
	delete(f.state.None, key)
	if f.unsure {
		f.sure[key] = true
	}
	if all != nil && len(all) == 0 { // of a merge: both sides have taken away all
		f.state.None[key] = true
	}
	f.dirty = true
	delete(f.attrsAt, key)
	for k := range native {
		if _, ok := all[k]; !ok && k != attrLocked && k != attrPrivate {
			if err := removeAttr(h, k); err != nil {
				return fmt.Errorf("%s: %s: %w", key, k, err)
			}
		}
	}
	for k, v := range all {
		if had, ok := native[k]; f.ours(k) && k != attrLocked && (!ok || !bytes.Equal(had, v)) {
			_ = writeAttr(h, k, v) // it is looked at below
		}
	}
	if now, err := h.Stat(); err == nil && !fi.IsDir() && !now.ModTime().Equal(fi.ModTime()) {
		_ = r.Chtimes(p, time.Time{}, fi.ModTime())
	}
	if !fi.IsDir() {
		_ = syncSoft(h)
	}
	if v, ok := all[attrLocked]; ok && f.ours(attrLocked) {
		_ = writeAttr(h, attrLocked, v)
	}
	now, err := readAttrs(h)
	if err != nil {
		return err
	}
	for k, v := range all {
		if got, ok := now[k]; !f.ours(k) {
			f.hold(key, k, held{Value: v})
		} else if !ok || !bytes.Equal(got, v) {
			f.hold(key, k, held{Value: v, Has: ok, Seen: got, Tried: true})
		}
	}
	_, shut := now[attrPrivate]
	if _, ok := all[attrPrivate]; shut && !ok && f.ours(attrPrivate) {
		f.hold(key, attrPrivate, held{Not: true, Has: true})
	}
	if fi.IsDir() {
		return nil
	}
	// The content is the same: it is not to be read again for this.
	if fi, err = r.Lstat(p); err != nil {
		return err
	}
	if _, was := native[attrPrivate]; was == shut { // else the core is to look, for Item.Private
		f.said[key] = twin{realStamp(fi), before}
	}
	return nil
}

// private is whether what is at key by fi is closed to the other users, not
// for this device alone. f.mu is held.
func (f *Folder) private(key string, fi fs.FileInfo) bool {
	h, ok := f.state.Held[key][attrPrivate]
	if !ok && f.unsure && !f.sure[key] {
		return false
	}
	if !f.ours(attrPrivate) {
		return ok && !h.Not
	}
	return fi.Mode()&0o077 == 0 && !(ok && h.Not)
}

// closed notes of a file or folder just made, that it is closed here, by a hint
// (Item.Private) or by this user's umask: whether it is so for all, its
// attributes will tell. f.mu is held.
func (f *Folder) closed(key string) {
	if f.ours(attrPrivate) && !hidden(key) && !f.state.Early[key] {
		f.hold(key, attrPrivate, held{Not: true, Has: true})
	}
}

// closing notes on the disk that a file or folder is to be there closed, before it
// is, until the state is written (flush): killed in between, this device would tell
// the others to close theirs. f.mu is held.
func (f *Folder) closing(r *os.Root, key string) error {
	if !f.ours(attrPrivate) || hidden(key) {
		return nil
	}
	w, err := r.OpenFile(closingFile, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	b, _ := json.Marshal(closingLine{f.state.Nth, key})
	_, err = w.Write(append(b, '\n'))
	f.dirty, f.noted = true, true
	return errors.Join(err, w.Close())
}

// closingLine: Nth is of the state it is written after: one written since has it.
type closingLine struct {
	Nth uint64 `json:"nth"`
	Key string `json:"key"`
}

// killed takes what closing noted, and flush had not.
func (f *Folder) killed(b []byte) {
	for line := range bytes.Lines(b) {
		var l closingLine
		if json.Unmarshal(line, &l) != nil || l.Nth != f.state.Nth { // cut short: the file was not made yet
			continue
		}
		if f.noted = true; f.state.Held[l.Key][attrPrivate].Value == nil {
			f.hold(l.Key, attrPrivate, held{Not: true, Has: true})
		}
	}
}

// early gives a file that has just come the attributes that came before it.
// f.mu is held.
func (f *Folder) early(r *os.Root, key string) {
	if f.state.Early[key] {
		all := f.all(key, nil)
		if fi, err := f.lstat(r, key); err == nil {
			_ = f.apply(r, key, fi, all)
			delete(f.said, key)
		}
		return
	}
	// One replaced is another file, with the attributes copied to it: what was
	// locked is so again.
	if h := f.attrsAt[key].all; h != nil {
		if v, ok := h[attrLocked]; ok {
			if w, err := r.Open(f.at(key)); err == nil {
				_ = writeAttr(w, attrLocked, v)
				w.Close()
			}
		}
	}
}

// copyAttrs gives the file tmp all that src has but the lock.
func copyAttrs(r *os.Root, src *os.File, tmp string) {
	all, err := readAttrs(src)
	if err != nil || len(all) == 0 {
		return
	}
	w, err := r.OpenFile(tmp, os.O_RDWR, 0)
	if err != nil {
		return
	}
	defer w.Close()
	has, _ := readAttrs(w)
	for k, v := range all {
		if had, ok := has[k]; k != attrLocked && k != attrPrivate && (!ok || !bytes.Equal(had, v)) {
			_ = writeAttr(w, k, v)
		}
	}
}

// unlock lets the file be replaced or deleted.
func unlock(r *os.Root, p string) {
	h, err := r.Open(p)
	if err != nil {
		return
	}
	defer h.Close()
	if locked(h) {
		_ = removeAttr(h, attrLocked)
	}
}
