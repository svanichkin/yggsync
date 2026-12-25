package folder

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/sourcetest"
)

// cut breaks a connection off after so many bytes.
type cut struct {
	net.Conn
	left *atomic.Int64
}

func (c cut) Write(b []byte) (int, error) {
	if c.left.Add(-int64(len(b))) < 0 {
		c.Close()
		return 0, io.ErrClosedPipe
	}
	return c.Conn.Write(b)
}

// talk has two sync, broken off after left bytes.
func talk(a, b *device, left int64) error {
	x, y := net.Pipe()
	n := &atomic.Int64{}
	n.Store(left)
	c, stop := context.WithTimeout(ctx, 10*time.Minute)
	defer stop()
	sa, sb := a.n.Connect(c, cut{x, n}, b.n.Address()), b.n.Connect(c, cut{y, n}, a.n.Address())
	defer sa.Close()
	defer sb.Close()
	return errors.Join(sa.Sync(c), sb.Sync(c))
}

// Three devices do anything, and meet in any order: in the end their folders
// are the same, and no version is lost but those a person did away with.
func TestAnyOrder(t *testing.T) {
	setUmask(cmp.Or(os.Getenv("YGGSYNC_UMASK"), "022"))
	t.Parallel()
	runs := 40
	if s := os.Getenv("YGGSYNC_RUNS"); s != "" {
		runs = must2(strconv.Atoi(s))
	}
	if testing.Short() {
		runs = 6
	}
	for seed := range runs {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			anyOrder(t, uint64(seed))
		})
	}
}

// The same, where all that is made is closed to the others.
func TestAnyOrderStrict(t *testing.T) {
	t.Parallel()
	cmd := exec.Command(os.Args[0], "-test.run=^TestAnyOrder$", "-test.short", "-test.timeout=5m")
	cmd.Env = append(os.Environ(), "YGGSYNC_UMASK=077")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}

func anyOrder(t *testing.T, seed uint64) {
	rnd := rand.New(rand.NewPCG(seed, 1))
	o := Options{Conflict: Conflict(seed % 3)}
	all := devices(t, o, "a", "b", "c")
	gone := map[string]bool{}  // done away with by a person
	wrote := map[string]bool{} // every content
	names := []string{"x.bin", "y.bin", "d/x.bin", "d/in/y.bin", "e/x.bin", "d", "e"}
	n := 0
	drop := func(m map[string]string) {
		for _, v := range m {
			gone[v] = true
		}
	}
	under := func(d *device, p string) map[string]string {
		out := map[string]string{}
		for k, v := range d.all() {
			if (k == p || strings.HasPrefix(k, p+"/")) && !strings.HasSuffix(k, "/") {
				out[k] = v
			}
		}
		return out
	}
	for range 60 {
		i := rnd.IntN(len(all))
		d := all[i]
		p := names[rnd.IntN(len(names))]
		switch rnd.IntN(14) {
		case 10:
			d = d.killed(o)
			all[i] = d
		case 13: // closed as it looks through its folder, and is met with
			was := d
			var work sync.WaitGroup
			work.Go(func() { _ = was.Scan(ctx) })
			work.Go(func() { _ = talk(was, all[(i+1)%3], 1<<40) })
			time.Sleep(time.Duration(rnd.IntN(20_000)) * time.Microsecond)
			d = d.again(o)
			all[i] = d
			work.Wait()
		case 11, 12: // closed to others, or opened
			_ = os.Chmod(d.path(p), []fs.FileMode{0o600, 0o700, 0o644, 0o755}[rnd.IntN(4)])
			if fi, err := os.Stat(d.path(p)); err == nil && fi.IsDir() {
				_ = os.Chmod(d.path(p), 0o700|fi.Mode().Perm())
			}
		case 0, 1, 2, 3:
			if path.Ext(p) == "" {
				_ = os.Mkdir(d.path(p), 0o777)
				break
			}
			if os.MkdirAll(filepath.Dir(d.path(p)), 0o777) != nil {
				break // a file is there
			}
			if fi, err := os.Stat(d.path(p)); err == nil && fi.IsDir() {
				break
			}
			drop(under(d, p))
			n++
			v := fmt.Sprint("content ", n)
			if n%7 == 0 {
				v += strings.Repeat("-", 1<<20+n)
			}
			wrote[v] = true
			d.write(p, v)
		case 4:
			drop(under(d, p))
			must(t, os.RemoveAll(d.path(p)))
		case 5:
			q := names[rnd.IntN(len(names))]
			_ = os.MkdirAll(filepath.Dir(d.path(q)), 0o777)
			if path.Ext(q) == path.Ext(p) && len(under(d, q)) == 0 {
				_ = os.Rename(d.path(p), d.path(q))
			}
		case 6:
			if h, err := os.Open(d.path(p)); err == nil {
				if fi, err := h.Stat(); err == nil && !fi.IsDir() {
					_ = writeAttr(h, simAttr, fmt.Append(nil, n))
				}
				h.Close()
			}
		case 7:
			// Its disk is taken away while it is met with.
			d.scan()
			aside := d.dir + "-aside"
			must(t, os.Rename(d.dir, aside))
			_ = talk(d, all[(i+1)%3], 1<<40)
			must(t, os.Rename(aside, d.dir))
		case 8:
			d = d.again(o)
			all[i] = d
		default:
			b := all[(i+1+rnd.IntN(2))%3]
			d.scan()
			b.scan()
			_ = talk(d, b, rnd.Int64N(30_000))
		}
		if rnd.IntN(3) == 0 {
			d.scan()
		}
	}
	same := func() bool {
		x := all[0].all()
		for _, d := range all[1:] {
			if !maps.Equal(x, d.all()) || len(waiting(t, d)) != len(waiting(t, all[0])) {
				return false
			}
		}
		return true
	}
	for i := 0; ; i++ {
		for _, d := range all {
			d.scan()
		}
		err := errors.Join(talk(all[0], all[1], 1<<40), talk(all[1], all[2], 1<<40), talk(all[2], all[0], 1<<40))
		if err == nil && i > 2 && same() {
			break
		}
		if i > 3 {
			time.Sleep(300 * time.Millisecond) // a disk that keeps whole seconds
		}
		if i == 25 {
			for _, d := range all {
				t.Logf("%s: %.600q", d.name, fmt.Sprint(slices.Sorted(maps.Keys(d.all()))))
				t.Log(d.state)
			}
			t.Fatal("they are not the same in the end: ", err)
		}
	}
	have := map[string]bool{}
	for _, d := range all {
		for _, v := range d.all() {
			have[v] = true
		}
		for _, o := range must2(d.Old()) {
			have[string(must2(os.ReadFile(o.File)))] = true
		}
		for _, c := range waiting(t, d) {
			have[string(must2(os.ReadFile(c.Earlier)))] = true
		}
		must(t, d.n.Verify(ctx))
		for _, m := range []map[string]bool{d.state.Made, set(maps.Keys(d.state.Wait))} {
			for k := range m {
				if es := must2(os.ReadDir(d.path(k))); len(es) == 0 {
					t.Fatal("an empty folder is not told of: ", k)
				}
			}
		}
	}
	for v := range wrote {
		if !have[v] && !gone[v] {
			t.Fatalf("lost: %.20s", v)
		}
	}
	for k := range all[0].all() {
		if strings.HasSuffix(k, "/") {
			continue
		}
		x, _ := attrs{all[0].Folder}.Stat(k)
		for _, d := range all[1:] {
			if y, _ := (attrs{d.Folder}).Stat(k); x.Stamp != y.Stamp {
				t.Fatalf("the attributes of %s differ", k)
			}
		}
		for _, d := range all { // what is told of as closed is so
			b, _, _ := attrs{d.Folder}.look(k)
			fi := must2(os.Stat(d.path(k)))
			if runtime.GOOS != "windows" && strings.Contains(string(b), attrPrivate) && fi.Mode()&0o077 != 0 {
				t.Fatalf("%s is open on %s", k, d.name)
			}
		}
	}
}

var endings atomic.Int64

// killed is the device begun again after its program was killed: what was not on the
// disk is lost. (Its folders have other names: the one killed finds nothing there.)
func (d *device) killed(o Options) *device {
	d.t.Helper()
	n := endings.Add(1)
	core, dir := fmt.Sprint(d.core, "-", n), fmt.Sprint(d.dir, "-", n)
	must(d.t, os.Rename(d.core, core))
	must(d.t, os.Rename(d.dir, dir))
	must(d.t, os.Remove(filepath.Join(core, "lock")))
	return open(d.t, d.name, core, dir, o)
}

func set(keys iter.Seq[string]) map[string]bool {
	out := map[string]bool{}
	for k := range keys {
		out[k] = true
	}
	return out
}

// selfTold is a content one can tell to be whole.
func selfTold(n, size int) []byte {
	b := bytes.Repeat(fmt.Append(nil, n, " "), size)
	h := sha256.Sum256(b)
	return append([]byte(hex.EncodeToString(h[:])), b...)
}

func whole(b []byte) bool {
	if len(b) < 64 {
		return false
	}
	h := sha256.Sum256(b[64:])
	return hex.EncodeToString(h[:]) == string(b[:64])
}

// TestKilled kills a process that takes changes, time and again: at any moment
// each file is whole, the old one or the new.
func TestKilled(t *testing.T) {
	if dir := os.Getenv("YGGSYNC_KILLED"); dir != "" {
		setUmask(os.Getenv("YGGSYNC_UMASK"))
		takeOver(t, dir)
		return
	}
	t.Parallel()
	for _, umask := range []string{"022", "077"} {
		t.Run(umask, func(t *testing.T) {
			t.Parallel()
			killing(t, umask)
		})
	}
}

func killing(t *testing.T, umask string) {
	a := open(t, "a", t.TempDir(), t.TempDir(), Options{})
	must(t, a.n.Add(sourcetest.Node(t, "b").Address()))
	core, dir := t.TempDir(), t.TempDir()
	tmp := t.TempDir() // the one killed clears nothing away
	rnd := rand.New(rand.NewPCG(1, 1))
	kills := 25
	if testing.Short() {
		kills = 6
	}
	l := must2(net.Listen("tcp", "127.0.0.1:0"))
	defer l.Close()
	b := a.n.Devices()[0]
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			s := a.n.Connect(ctx, c, b)
			t.Cleanup(func() { s.Close() })
		}
	}()
	for i := range kills {
		for f := range 6 {
			size := 1000
			if f == 0 {
				size = 1 << 20
			}
			must(t, os.WriteFile(a.path(fmt.Sprint("f", f, ".bin")), selfTold(i*10+f, size), 0o666))
		}
		name := fmt.Sprint("d", i, "/f") // new ones each time
		must(t, os.Mkdir(filepath.Dir(a.path(name)), 0o777))
		must(t, os.WriteFile(a.path(name), []byte("1"), 0o666))
		a.scan()
		last := i == kills-1
		cmd := exec.Command(os.Args[0], "-test.run=^TestKilled$")
		cmd.Env = append(os.Environ(), "TMPDIR="+tmp, "TMP="+tmp, "YGGSYNC_UMASK="+umask, "YGGSYNC_KILLED="+core+"\n"+dir+"\n"+l.Addr().String())
		out := &bytes.Buffer{}
		cmd.Stdout, cmd.Stderr = out, out
		must(t, cmd.Start())
		if !last {
			time.Sleep(time.Duration(20+rnd.IntN(200)) * time.Millisecond)
			_ = cmd.Process.Kill()
		}
		if err := cmd.Wait(); last && err != nil {
			t.Fatal(err, out)
		}
		for _, e := range must2(os.ReadDir(dir)) {
			if !e.IsDir() && !junk(e.Name()) && !strings.HasPrefix(e.Name(), double) && !whole(must2(os.ReadFile(filepath.Join(dir, e.Name())))) {
				t.Fatalf("killed, it left a broken %s", e.Name())
			}
		}
	}
	for f := range 6 {
		name := fmt.Sprint("f", f, ".bin")
		if !bytes.Equal(must2(os.ReadFile(filepath.Join(dir, name))), must2(os.ReadFile(a.path(name)))) {
			t.Fatalf("%s is not the same in the end", name)
		}
	}
	// Those closed there by the umask alone, are not here.
	for k := range a.all() {
		if must2(os.Stat(a.path(k))).Mode()&0o044 != 0o044 && runtime.GOOS != "windows" {
			t.Errorf("%s is closed", k)
		}
	}
}

func takeOver(t *testing.T, where string) {
	w := strings.Split(where, "\n")
	b := open(t, "b", w[0], w[1], Options{})
	a := sourcetest.Node(t, "a").Address()
	must(t, b.n.Add(a))
	s := b.n.Connect(ctx, must2(net.Dial("tcp", w[2])), a)
	defer s.Close()
	must(t, s.Sync(ctx))
}
