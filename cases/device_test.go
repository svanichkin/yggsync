// Package cases has the cases of use, one by one, each with what is to come of
// it: over folders, databases, and a folder on one device with a database on
// the other.
package cases

import (
	"context"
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
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/folder"
	"github.com/svanichkin/yggsync/internal/disk"
	"github.com/svanichkin/yggsync/kv"
	"github.com/svanichkin/yggsync/sourcetest"
)

var ctx = context.Background()

func TestMain(m *testing.M) {
	disk.Sync = func(*os.File) error { return nil } // seconds, on a busy disk
	locks, err := os.MkdirTemp("", "yggsync-locks")
	if err != nil {
		panic(err)
	}
	disk.LockUser = func(name string) (io.Closer, error) { return disk.Lock(filepath.Join(locks, name)) }
	code := m.Run()
	_ = os.RemoveAll(locks)
	os.Exit(code)
}

func must(t testing.TB, errs ...error) {
	t.Helper()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

func get[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// table is an app's database: rows by id.
type table struct {
	mu   sync.Mutex
	rows map[string]string
	at   map[string]time.Time // when each was changed
	err  error
}

func newTable() *table { return &table{rows: m{}, at: map[string]time.Time{}} }

// timed is a table with a column for the time of the change.
type timed struct{ *table }

func (a timed) Modified(k string) (time.Time, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.at[k], a.err
}

func (a timed) SetAt(k string, v []byte, at time.Time) error {
	err := a.Set(k, v)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.at[k] = at
	return err
}

func (a *table) Get(k string) ([]byte, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	v, ok := a.rows[k]
	return []byte(v), ok && a.err == nil, a.err
}

func (a *table) Set(k string, v []byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err == nil {
		a.rows[k], a.at[k] = string(v), time.Now()
	}
	return a.err
}

func (a *table) Delete(k string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err == nil {
		delete(a.rows, k)
	}
	return a.err
}

func (a *table) Keys() ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Collect(maps.Keys(a.rows)), a.err
}

func (a *table) fail(err error) { a.mu.Lock(); a.err = err; a.mu.Unlock() }

// A note is a row "title|text" in the database, and a file "id.md" of "#
// title", an empty line and the text in the folder.
var notes = &kv.Form{
	Name: func(id string) string { return id + ".md" },
	Key: func(name string) string {
		id, ok := strings.CutSuffix(name, ".md")
		if !ok || strings.HasPrefix(name, ".") || strings.Contains(name, "/") {
			return ""
		}
		return id
	},
	Encode: func(_ string, row []byte) ([]byte, error) {
		title, text, ok := strings.Cut(string(row), "|")
		if !ok {
			return nil, errors.New("not a row")
		}
		return []byte("# " + title + "\n\n" + text), nil
	},
	Decode: func(_ string, file []byte) ([]byte, error) {
		title, text, ok := strings.Cut(string(file), "\n\n")
		if !ok || !strings.HasPrefix(title, "# ") {
			return nil, errors.New("not a note")
		}
		return []byte(title[2:] + "|" + text), nil
	},
}

type kind int

const (
	files kind = iota
	base
)

func (k kind) String() string { return [...]string{"folder", "database"}[k] }

type rule struct {
	conflict folder.Conflict // kv's are in the same order
	resolver func(now, earlier string) string
}

// device has notes, id → text, whatever they are kept in.
type device struct {
	t    *testing.T
	n    *yggsync.Node
	kind kind
	name string
	core string
	dir  string
	db   *table
	// noTimes: the database does not know when its rows were changed.
	noTimes bool
	rule    rule
	f       *folder.Folder
	s       *kv.Store
	errs    *problems
	more    func(*folder.Options)
}

type problems struct {
	mu  sync.Mutex
	all []error
}

func (p *problems) add(_, key string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.all = append(p.all, fmt.Errorf("%s: %w", key, err))
}

func (p *problems) has(err error) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.ContainsFunc(p.all, func(e error) bool { return errors.Is(e, err) })
}

func newDevice(t *testing.T, name string, k kind, r rule) *device {
	d := &device{t: t, kind: k, name: name, core: t.TempDir(), dir: t.TempDir(), db: newTable(), rule: r, errs: &problems{}}
	d.on(false)
	t.Cleanup(d.off)
	return d
}

// on starts the program on the device.
func (d *device) on(lost bool) {
	d.t.Helper()
	d.n = sourcetest.NodeIn(d.t, d.name, d.core)
	must(d.t, d.share(lost))
}

func (d *device) share(lost bool) (err error) {
	switch d.kind {
	case files:
		o := folder.Options{Conflict: d.rule.conflict, Text: func(string) bool { return false }, Adopt: lost}
		if r := d.rule.resolver; r != nil {
			o.Resolver = func(_ context.Context, now, earlier string) (string, error) {
				x, err := os.ReadFile(now)
				y, err2 := os.ReadFile(earlier)
				if err := errors.Join(err, err2); err != nil {
					return "", err
				}
				out := filepath.Join(d.core, "result")
				return out, os.WriteFile(out, []byte(head+r(strings.TrimPrefix(string(x), head), strings.TrimPrefix(string(y), head))), 0o666)
			}
		}
		if d.more != nil {
			d.more(&o)
		}
		d.f, err = folder.Share(d.n, "notes", d.dir, o)
	case base:
		o := kv.Options{Conflict: kv.Conflict(d.rule.conflict), Form: notes, Anew: lost}
		if r := d.rule.resolver; r != nil {
			o.Resolver = func(_ context.Context, _ string, now, earlier []byte) ([]byte, error) {
				return []byte(row + r(strings.TrimPrefix(string(now), row), strings.TrimPrefix(string(earlier), row))), nil
			}
		}
		var store kv.KV = timed{d.db}
		if d.noTimes {
			store = d.db
		}
		d.s, err = kv.Share(d.n, "notes", store, o)
	}
	return err
}

func (d *device) off() {
	if d.f != nil {
		_ = d.f.Close()
	}
	if d.s != nil {
		_ = d.s.Close()
	}
	_ = d.n.Close()
	d.f, d.s = nil, nil
}

const head, row = "# title\n\n", "title|"

func (d *device) path(p string) string { return filepath.Join(d.dir, filepath.FromSlash(p)) }

func (d *device) write(p, data string) {
	d.t.Helper()
	must(d.t, os.MkdirAll(filepath.Dir(d.path(p)), 0o777), os.WriteFile(d.path(p), []byte(data), 0o666))
}

// put is the user's change of a note.
func (d *device) put(id, text string) {
	d.t.Helper()
	if d.kind == files {
		d.write(id+".md", head+text)
	} else {
		must(d.t, d.db.Set(id, []byte(row+text)))
	}
}

func (d *device) del(id string) {
	d.t.Helper()
	if d.kind == files {
		must(d.t, os.Remove(d.path(id+".md")))
	} else {
		must(d.t, d.db.Delete(id))
	}
}

func (d *device) rename(from, to string) {
	d.t.Helper()
	if d.kind == files {
		must(d.t, os.Rename(d.path(from+".md"), d.path(to+".md")))
		return
	}
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	d.db.rows[to], d.db.at[to] = d.db.rows[from], d.db.at[from]
	delete(d.db.rows, from)
}

// scan has what the user changed be found, if the program runs.
func (d *device) scan() {
	d.t.Helper()
	if d.f != nil {
		must(d.t, d.f.Scan(ctx))
	}
	if d.s != nil {
		must(d.t, d.s.Scan(ctx))
	}
}

// notes are what the user sees: what waits is not among it.
func (d *device) notes() map[string]string {
	d.t.Helper()
	out := map[string]string{}
	if d.kind == base {
		d.db.mu.Lock()
		defer d.db.mu.Unlock()
		for k, v := range d.db.rows {
			if !kv.IsConflict(k) {
				out[k] = strings.TrimPrefix(v, row)
			}
		}
		return out
	}
	for k, v := range d.files() {
		out[strings.TrimSuffix(k, ".md")] = strings.TrimPrefix(v, head)
	}
	return out
}

// files are the files there are, and the folders, with "/".
func (d *device) files() map[string]string {
	d.t.Helper()
	out := map[string]string{}
	must(d.t, filepath.WalkDir(d.dir, func(p string, e fs.DirEntry, err error) error {
		if err != nil || p == d.dir {
			return err
		}
		k := filepath.ToSlash(get(filepath.Rel(d.dir, p)))
		if e.IsDir() {
			if k == ".yggsync" {
				return fs.SkipDir
			}
			out[k+"/"] = ""
			return nil
		}
		b, err := os.ReadFile(p)
		out[k] = string(b)
		return err
	}))
	return out
}

func know(t *testing.T, all ...*device) {
	t.Helper()
	for _, a := range all {
		for _, b := range all {
			if a != b {
				must(t, a.n.Add(b.n.Address()))
			}
		}
	}
}

// line is a connection that breaks when a side has written so many bytes.
type line struct {
	net.Conn
	left *atomic.Int64 // nil: it does not
	went *atomic.Int64
}

func (l line) Write(b []byte) (int, error) {
	if l.left != nil && l.left.Add(-int64(len(b))) < 0 {
		l.Conn.Close()
		return 0, io.ErrClosedPipe
	}
	l.went.Add(int64(len(b)))
	return l.Conn.Write(b)
}

const whole = -1

// talk has two exchange what they have, a's side broken off after cutA bytes of
// its own, b's after cutB (whole: not).
func talk(a, b *device, cutA, cutB int64) (went int64, err error) {
	x, y := net.Pipe()
	c, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	var bytes atomic.Int64
	cut := func(c net.Conn, n int64) net.Conn {
		if n == whole {
			return line{c, nil, &bytes}
		}
		left := new(atomic.Int64)
		left.Store(n)
		return line{c, left, &bytes}
	}
	sa := a.n.Connect(c, cut(x, cutA), b.n.Address())
	sb := b.n.Connect(c, cut(y, cutB), a.n.Address())
	defer sa.Close()
	defer sb.Close()
	if err = sa.Sync(c); err == nil {
		err = sb.Pull(c)
	}
	return bytes.Load(), err
}

func meet(a, b *device) (went int64) {
	a.t.Helper()
	a.scan()
	b.scan()
	for range 2 {
		n, err := talk(a, b, whole, whole)
		must(a.t, err)
		went += n
	}
	return went
}

func entries(ds []*device) (n int) {
	for _, d := range ds {
		for _, err := range d.n.History() {
			must(d.t, err)
			n++
		}
	}
	return n
}

// settle has all meet, until nothing is changed by it any more: which is to be
// soon, or it is for ever. The journals are whole, and so is all they tell of.
func settle(ds ...*device) {
	t := ds[0].t
	t.Helper()
	was := -1
	for round := 0; ; round++ {
		for i, a := range ds {
			for _, b := range ds[i+1:] {
				meet(a, b)
			}
		}
		n := entries(ds)
		if n == was {
			break
		}
		if was = n; round == 8 {
			t.Fatal("the devices go on changing each other")
		}
	}
	for _, d := range ds {
		must(t, d.n.Verify(ctx))
	}
}

// want is that all have come to the same, and to this.
func want(t *testing.T, notes map[string]string, ds ...*device) {
	t.Helper()
	settle(ds...)
	for _, d := range ds {
		if got := d.notes(); !maps.Equal(got, notes) {
			t.Fatalf("%s (%v) has %v, not %v", d.name, d.kind, got, notes)
		}
	}
}

// later is for the next change to be of a later time, a file's too: those go by steps,
// and are behind the clock (by 25 ms on a busy Linux).
func later() {
	f, err := os.CreateTemp("", "later")
	if err != nil {
		panic(err)
	}
	defer os.Remove(f.Name())
	defer f.Close()
	for now := time.Now(); ; time.Sleep(time.Millisecond) {
		_, err := f.WriteAt([]byte{1}, 0)
		fi, err2 := f.Stat()
		if err := errors.Join(err, err2); err != nil {
			panic(err)
		}
		if fi.ModTime().Sub(now) > 2*time.Millisecond {
			return
		}
	}
}

type m = map[string]string

// pairs runs a case for two devices of each kind, whichever of the two is to
// settle conflicts.
func pairs(t *testing.T, r rule, f func(t *testing.T, a, b *device)) {
	t.Parallel()
	for _, k := range [][2]kind{{files, files}, {base, base}, {files, base}, {base, files}} {
		for _, names := range [][2]string{{"a", "b"}, {"b", "a"}} {
			t.Run(fmt.Sprintf("%v-%v-%s", k[0], k[1], names[0]), func(t *testing.T) {
				t.Parallel()
				a, b := newDevice(t, names[0], k[0], r), newDevice(t, names[1], k[1], r)
				know(t, a, b)
				f(t, a, b)
			})
		}
	}
}
