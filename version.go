package yggsync

import (
	"maps"
	"time"
)

// Version is which changes an item has seen: for each device, the number of
// its last one. A device's numbers for a key only go up.
type Version map[string]uint64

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

// bump is v and one more change by device. The number is the clock's
// milliseconds where they are ahead: a device that lost its index does not
// give out again the numbers it gave before.
func (v Version) bump(device string, now time.Time) Version {
	b := v.join(nil)
	b[device] = max(b[device]+1, uint64(max(now.UnixMilli(), 0)))
	return b
}
