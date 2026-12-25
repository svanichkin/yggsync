package folder

import (
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/internal/disk"
)

// TestMeasure is for scripts/measure.sh: YGGSYNC_MEASURE=files or big, and
// YGGSYNC_N files or MiB.
func TestMeasure(t *testing.T) {
	what := os.Getenv("YGGSYNC_MEASURE")
	if what == "" {
		t.Skip()
	}
	n := must2(strconv.Atoi(os.Getenv("YGGSYNC_N")))
	disk.Sync = (*os.File).Sync
	a, b := two(t, Options{})
	start, before := time.Now(), free(t, a.dir)
	step := func(name string, f func()) {
		f()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		now := free(t, a.dir)
		fmt.Printf("%-40s %7.1f s, %6d MB of disk, %5d MB of memory taken from the system\n", name, time.Since(start).Seconds(), (int64(before)-int64(now))>>20, m.Sys>>20)
		start, before = time.Now(), free(t, a.dir)
	}
	sync := func() { must(t, talk(a, b, 1<<50)) }
	switch what {
	case "files":
		step("write", func() {
			for i := range n {
				if i%500 == 0 {
					must(t, os.MkdirAll(a.path(fmt.Sprint("d", i/500)), 0o777))
				}
				must(t, os.WriteFile(a.path(fmt.Sprintf("d%d/f%d.txt", i/500, i)), fmt.Append(nil, "file ", i), 0o666))
			}
		})
		step("first scan", a.scan)
		step("sync", sync)
		step("scan, nothing changed", a.scan)
		step("scan of the other", b.scan)
		a = a.again(Options{})
		step("begin again", a.scan)
		a.write("d1/f501.txt", "one more")
		step("scan, one changed", a.scan)
		if p := os.Getenv("YGGSYNC_PROFILE"); p != "" { // of this step alone
			w := must2(os.Create(p))
			must(t, pprof.StartCPUProfile(w))
			defer pprof.StopCPUProfile()
		}
		step("sync of one", sync)
		step("sync of nothing", sync)
	case "big":
		step("write", func() {
			f := must2(os.Create(a.path("big.bin")))
			must2(io.CopyN(f, rand.Reader, int64(n)<<20))
			must(t, f.Close())
		})
		step("first scan", a.scan)
		step("sync", sync)
		f := must2(os.OpenFile(a.path("big.bin"), os.O_RDWR, 0))
		must2(f.WriteAt(make([]byte, 1<<20), int64(n)<<19))
		must(t, f.Close())
		step("1 MB changed: scan", a.scan)
		step("1 MB changed: sync", sync)
		must(t, os.Rename(a.path("big.bin"), a.path("other.bin")))
		step("renamed: scan", a.scan)
		step("renamed: sync", sync)
	}
	same(t, map[string]string{}, []*device{}...)
}

func free(t *testing.T, dir string) uint64 {
	n, _, err := space(dir)
	must(t, err)
	return n
}
