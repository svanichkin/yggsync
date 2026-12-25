package yggsync

import (
	"maps"
	"strings"
	"time"
)

// Version is which changes an item has seen: for each writer, the number of
// its last one. A writer is a device with one index: its address, and after
// "/" the index's own name. A device that lost its index is another writer: what
// it has may be old (from a backup), and is not on top of its changes
// before. A writer's numbers for a key only go up.
type Version map[string]uint64

// maxNumber is the highest number a version may have. By the clock none comes near
// it: only a device that turned bad gives it.
const maxNumber = 1 << 53

// found is the end of a writer's name for what the first look into a source
// found, of a time that is not known: a change of a known time wins over it.
const found = "?"

// justFound reports whether nobody is known to have changed it.
func (v Version) justFound() bool {
	for w := range v {
		if !strings.HasSuffix(w, found) {
			return false
		}
	}
	return len(v) > 0
}

type order int

const (
	equal order = iota
	older
	newer
	concurrent // each has a change the other has not seen
)

func (v Version) compare(o Version) order {
	var less, more bool
	for d, n := range v {
		more = more || n > o[d]
	}
	for d, n := range o {
		less = less || n > v[d]
	}
	switch {
	case less && more:
		return concurrent
	case less:
		return older
	case more:
		return newer
	}
	return equal
}

// join is a version that has seen both.
func (v Version) join(o Version) Version {
	j := maps.Clone(v)
	if j == nil {
		j = Version{}
	}
	for d, n := range o {
		j[d] = max(j[d], n)
	}
	return j
}

// bump is v and one more change by writer. The number is the clock's
// milliseconds where they are ahead: an index put back from a backup does not
// give out again the numbers it gave before.
//
// One that is at maxNumber already goes on no more: see index.goesOn.
func (v Version) bump(writer string, now time.Time) Version {
	b := v.join(nil)
	b[writer] = max(b[writer]+1, uint64(max(now.UnixMilli(), 0)))
	return b
}
