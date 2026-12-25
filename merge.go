package yggsync

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/svanichkin/yggsync/internal/disk"
)

const (
	mergeMax = 16 << 20 // the longest item merged
	pastMax  = 8        // contents kept of an item to merge from
)

var errTooBig = errors.New("yggsync: too big to merge")

func sectionOf(f io.ReaderAt, size int64) io.Reader { return io.NewSectionReader(f, 0, size) }

func readAll(f io.ReaderAt, size int64) ([]byte, error) {
	if size > mergeMax {
		return nil, errTooBig
	}
	b := make([]byte, size)
	_, err := io.ReadFull(sectionOf(f, size), b)
	return b, err
}

func (n *Node) basePath(c *collection, key, id string) string {
	return filepath.Join(n.cfg.Dir, "base", c.dir+"-"+short(key)+"-"+id)
}

// keepPast keeps e's content for a merge to come, and hands on to e those
// kept of the entry it replaces: the ones other devices may know. A failure
// only leaves a merge with no base.
func (n *Node) keepPast(c *collection, e *entry, from Content) {
	was := c.idx.entries[e.Key]
	if was != nil {
		e.Past = slices.Clone(was.Past)
		if !was.Deleted {
			if !was.Own || was.Seq <= c.idx.shown {
				e.Past = append(e.Past, past{was.Version, was.id()})
			} else if !slices.ContainsFunc(e.Past, func(p past) bool { return p.ID == was.id() }) && was.id() != e.id() {
				_ = os.Remove(n.basePath(c, e.Key, was.id()))
			}
		}
		for len(e.Past) > pastMax {
			old := e.Past[0].ID
			e.Past = e.Past[1:]
			if old != e.id() && !slices.ContainsFunc(e.Past, func(p past) bool { return p.ID == old }) {
				_ = os.Remove(n.basePath(c, e.Key, old))
			}
		}
	}
	if from == nil || e.Deleted || e.Size > mergeMax {
		return
	}
	p := n.basePath(c, e.Key, e.id())
	if _, err := os.Stat(p); err == nil {
		return
	}
	if b, err := readAll(from, e.Size); err == nil {
		// Its hash goes before it: so there is no wait for the disk here, for
		// each item, and what the power cut short is no base.
		h := sha256.Sum256(b)
		_ = disk.WriteSoft(p, append(h[:], b...))
	}
}

// baseOf is the last content of key both versions came from.
func (n *Node) baseOf(c *collection, l *entry, theirs Version) []byte {
	for _, p := range slices.Backward(l.Past) {
		if o := p.Version.compare(theirs); o == older || o == equal {
			b, err := os.ReadFile(n.basePath(c, l.Key, p.ID))
			if err != nil || len(b) < sha256.Size {
				return nil
			}
			h, b := b[:sha256.Size], b[sha256.Size:]
			if got := sha256.Sum256(b); !bytes.Equal(got[:], h) {
				return nil
			}
			return b
		}
	}
	return nil
}

// conflictKey is where the side that lost goes: the same key on every
// device that settles the conflict.
func conflictKey(r *Record) string {
	return beside(r.Key, ".conflict-"+time.UnixMilli(r.Modified).UTC().Format("20060102-150405")+"-"+r.id()[:8])
}

// beside is the key with more put before its extension.
func beside(key, more string) string {
	dir, name := path.Split(key)
	ext := path.Ext(name)
	if ext == name { // ".profile"
		ext = ""
	}
	return dir + strings.TrimSuffix(name, ext) + more + ext
}
