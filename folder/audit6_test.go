//go:build darwin || linux

package folder

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
)

func (d *device) ends() {
	d.t.Helper()
	must(d.t, d.Close())
	must(d.t, d.n.Close())
}

func (d *device) begins(o Options) *device {
	d.t.Helper()
	return open(d.t, d.name, d.core, d.dir, o)
}

func (d *device) events() (n int) {
	for range d.n.History() {
		n++
	}
	return n
}

func noTag(name string) bool { return name != tag }

// as006 has the state be as v0.0.6 left it: with no word of "private" of its own,
// and of the files another device said it of, held as an attribute it does not know.
func (d *device) as006(said ...string) {
	d.t.Helper()
	b, err := os.ReadFile(d.path(stateFile))
	must(d.t, err)
	var s state
	must(d.t, json.Unmarshal(b, &s))
	s.Private = false
	for k, h := range s.Held {
		if h[attrPrivate].Not {
			delete(h, attrPrivate)
		}
		if len(h) == 0 {
			delete(s.Held, k)
		}
	}
	for _, k := range said {
		s.Held[k] = map[string]held{attrPrivate: {Value: []byte{}}}
	}
	b, err = json.Marshal(s)
	must(d.t, err)
	must(d.t, os.WriteFile(d.path(stateFile), b, 0o600))
}

// What was held for a file is put on it, once this device may: a key is closed, a
// tag is there.
func TestHeldPutOnLater(t *testing.T) {
	a, b := two(t, Options{})
	skipOddUmask(t, a)
	b.ends()
	b = b.begins(Options{Attrs: func(n string) bool { return n != tag && n != attrPrivate }})
	a.secret("key", "1")
	a.write("d/f", "1")
	a.setAttr("d", tag, "blue")
	a.setAttr("key", tag, "red")
	meet(t, a, b)
	must(t, os.Chmod(b.path("key"), 0o644)) // as v0.0.6 made it
	b.scan()
	if got := b.attrsOn("key"); len(got) != 0 {
		t.Fatal(got)
	}
	b.ends()
	b = b.begins(Options{})
	modes(t, 0o600, "key", a, b)
	sameAttrs(t, "key", map[string]string{tag: "red", attrPrivate: ""}, a, b)
	sameAttrs(t, "d", map[string]string{tag: "blue"}, a, b)
	if b.state.Held["key"] != nil {
		t.Fatal(b.state.Held)
	}
	meet(t, a, b)
	was := a.events() + b.events()
	meet(t, a, b)
	if now := a.events() + b.events(); now != was {
		t.Fatal("changes with nothing done", now-was)
	}
}

// One that did not stay on the file is not tried at each start.
func TestHeldTriedOnce(t *testing.T) {
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{})
	a.write("f", "1")
	a.scan()
	a.mu.Lock()
	a.hold("f", tag, held{Value: []byte("red"), Tried: true})
	a.hold("gone", tag, held{Value: []byte("red")})
	a.mu.Unlock()
	a.fitted = false
	if news, err := a.fit(); news || err != nil {
		t.Fatal(news, err)
	}
	if news, err := a.fit(); news || err != nil {
		t.Fatal(news, err)
	}
	if got := a.attrsOn("f"); len(got) != 0 {
		t.Fatal(got)
	}
}

// So it is noted of one the system does not take.
func TestTriedNoted(t *testing.T) {
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{})
	a.write("f", "1")
	a.scan()
	long := xattrPrefix + "user." + strings.Repeat("x", 300)
	it, err := (attrs{a.Folder}).Put(yggsync.Item{Key: "f"}, strings.NewReader(string(encode(map[string][]byte{long: {1}}))), "")
	must(t, err)
	if h := a.state.Held["f"][long]; !h.Tried || h.Has || it.Size == 0 {
		t.Fatal(h, it)
	}
}

// What cannot be put on now stays held.
func TestHeldNotPutOn(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads all")
	}
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{})
	a.write("f", "1")
	a.scan()
	a.mu.Lock()
	a.hold("f", tag, held{Value: []byte("red")})
	a.mu.Unlock()
	must(t, os.Chmod(a.path("f"), 0))
	a.fitted = false
	if _, err := a.fit(); err == nil || string(a.state.Held["f"][tag].Value) != "red" {
		t.Fatal(err, a.state.Held)
	}
	must(t, os.Chmod(a.path("f"), 0o644))
	a.scan()
	sameAttrs(t, "f", map[string]string{tag: "red"}, a)
}

// forAll is whether the others are told that it is closed.
func (d *device) forAll(key string) bool {
	d.t.Helper()
	b, _, err := (attrs{d.Folder}).look(key)
	if errors.Is(err, fs.ErrNotExist) {
		return false
	}
	must(d.t, err)
	it, err := (content{d.Folder}).Stat(key)
	must(d.t, err)
	if it.Private != strings.Contains(string(b), attrPrivate) {
		d.t.Fatalf("%s: %v, and %s", key, it.Private, b)
	}
	return it.Private
}

// A folder shared for the first time, with a strict umask: what is closed in it is so
// for all, after another start too.
func TestUmaskFirst(t *testing.T) {
	defer syscall.Umask(syscall.Umask(0o077))
	dir := t.TempDir()
	must(t, os.WriteFile(filepath.Join(dir, "key"), []byte("1"), 0o600))
	a := open(t, "a", t.TempDir(), dir, Options{})
	for range 2 {
		if !a.forAll("key") {
			t.Fatal("not told")
		}
		a = a.again(Options{})
	}
}

// Files closed by the umask alone, of the version that did not note it, are not
// closed on the other devices after it.
func TestUmaskOfBefore(t *testing.T) {
	a, b := two(t, Options{})
	skipOddUmask(t, a)
	a.write("page", "1")
	a.write("site/x", "1")
	a.secret("key", "1")
	a.setAttr("page", tag, "red")
	defer syscall.Umask(syscall.Umask(0o077))
	meet(t, a, b)
	b.ends()
	b.as006("key")
	b = b.begins(Options{})
	meet(t, a, b)
	meet(t, a, b)
	modes(t, 0o644, "page", a)
	modes(t, 0o755, "site", a)
	modes(t, 0o600, "page", b)
	modes(t, 0o600, "key", a, b)
	sameAttrs(t, "page", map[string]string{tag: "red"}, a)
	// From now on it is noted: one closed here is closed for all, after another start too.
	for _, k := range []string{"mine", "mine 2"} {
		b.secret(k, "1")
		meet(t, a, b)
		if !b.forAll(k) || b.forAll("page") || !b.forAll("key") {
			t.Fatal(k)
		}
		b = b.again(Options{})
	}
	modes(t, 0o644, "page", a)
	// One put back that was closed for all, before the first look.
	must(t, os.Remove(a.path("key")))
	meet(t, a, b)
	old, err := b.Old()
	must(t, err)
	b.mu.Lock()
	b.unsure = true
	b.mu.Unlock()
	must(t, b.Restore(ctx, old[len(old)-1]))
	if !b.forAll("key") {
		t.Fatal("open")
	}
}

// The attributes come before the first look: what they say is known.
func TestUmaskOfBeforeTold(t *testing.T) {
	a, b := two(t, Options{})
	skipOddUmask(t, a)
	a.write("page", "1")
	a.secret("key", "1")
	defer syscall.Umask(syscall.Umask(0o077))
	meet(t, a, b)
	r, err := b.open()
	must(t, err)
	defer r.Close()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state.Private, b.unsure = false, true
	clear(b.state.Held)
	for key, want := range map[string]string{"page": "", "key": `{"private":""}`} {
		fi, err := b.lstat(r, key)
		must(t, err)
		if b.private(key, fi) {
			t.Error(key, "is told of as closed")
		}
		if want != "" {
			must(t, b.apply(r, key, fi, map[string][]byte{attrPrivate: {}}))
		}
		for range 2 {
			got, err := b.attrsOf(r, key, must2(b.lstat(r, key)))
			if must(t, err); string(got) != want {
				t.Errorf("%s: %s, not %s", key, got, want)
			}
		}
	}
}

// The program began while the folder's disk was not connected: what is held for its
// files is known when it is back, and nothing is taken away on the other devices.
func TestAwayAtStart(t *testing.T) {
	for _, lost := range []bool{false, true} {
		a, b := two(t, Options{})
		b.ends()
		b = b.begins(Options{Attrs: noTag})
		a.write("f", "1")
		a.setAttr("f", tag, "red")
		meet(t, a, b)
		b.ends()
		must(t, os.Rename(b.dir, b.dir+"-off"))
		b = b.begins(Options{Attrs: noTag})
		if !b.Waiting() {
			t.Fatal("not waiting")
		}
		if lost {
			must(t, os.WriteFile(b.dir+"-off/"+stateFile, []byte("{"), 0o600))
		}
		must(t, os.Rename(b.dir+"-off", b.dir))
		if lost { // met before the Scan
			if _, err := (attrs{b.Folder}).Stat("f"); !errors.Is(err, yggsync.ErrAway) {
				t.Fatal(err)
			}
		}
		for range 3 {
			meet(t, a, b)
		}
		sameAttrs(t, "f", map[string]string{tag: "red"}, a)
		if string(b.state.Held["f"][tag].Value) != "red" || b.Waiting() || b.n.Waiting("docs#attrs") {
			t.Fatal(lost, b.state.Held)
		}
		must(t, b.Close())
	}
}

// Closed, it changes nothing: the folder may be another program's.
func TestNothingAfterClose(t *testing.T) {
	a, b := two(t, Options{Conflict: Ask})
	a.write("f", "1")
	meet(t, a, b)
	a.write("f", "22")
	a.scan()
	time.Sleep(5 * time.Millisecond)
	b.write("f", "333")
	meet(t, a, b)
	meet(t, a, b)
	w, err := a.Conflicts()
	must(t, err)
	old, err := a.Old()
	must(t, err)
	if len(w) != 1 || len(old) == 0 {
		t.Fatal(w, old)
	}
	try := func(want error) {
		t.Helper()
		was := a.all()
		for what, err := range map[string]error{
			"Restore": a.Restore(ctx, old[0]), "Resolve": a.Resolve(ctx, w[0], Earlier), "Scan": a.Scan(ctx),
		} {
			if err == nil || want != nil && !errors.Is(err, want) {
				t.Errorf("%s: %v", what, err)
			}
		}
		same(t, was, a)
		if _, err := os.Stat(w[0].Earlier); err != nil {
			t.Error(err)
		}
	}
	must(t, a.n.Close())
	try(nil)
	must(t, a.Close())
	try(ErrClosed)
}

// Close waits for what was begun.
func TestCloseWaits(t *testing.T) {
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{})
	done, err := a.enter()
	must(t, err)
	ended := make(chan error)
	go func() { ended <- a.Close() }()
	select {
	case <-ended:
		t.Fatal("it did not wait")
	case <-time.After(50 * time.Millisecond):
	}
	done()
	must(t, <-ended)
}

// Of two changed in one and the same millisecond both stay, if they are to.
func TestBothOfOneMoment(t *testing.T) {
	a, b := two(t, Options{Conflict: KeepBoth})
	now := time.Now()
	for i, d := range []*device{a, b} {
		d.write("pic", "by "+d.name)
		must(t, os.Chtimes(d.path("pic"), now, now.Add(time.Duration(i)*time.Millisecond)))
	}
	meet(t, a, b)
	meet(t, a, b)
	if got := a.all(); len(got) != 2 || got["pic"] != "by b" {
		t.Fatal(got)
	}
}

// But of two that wait, those are the answers of two Resolvers.
func TestAnswersOfOneMoment(t *testing.T) {
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{Conflict: Ask})
	for more, waits := range map[int64]bool{0: false, 1: false, 2: true} {
		if got := a.copyKey(yggsync.Item{Key: "k", Modified: 5}, yggsync.Item{Key: "k", Modified: 5 + more}); (got != "") != waits {
			t.Error(more, got)
		}
	}
}
