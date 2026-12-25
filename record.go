package yggsync

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"unicode/utf8"
)

const (
	minBlock  = 128 << 10
	maxBlocks = 2048 // of one item, as long as its block is under maxBlock
	maxBlock  = 64 << 20
	hashSize  = sha256.Size

	maxKey  = 4096
	maxMeta = 1024
	maxSize = maxBlock * maxBlocks // 128 GiB: its hashes fit in one frame
)

// blockSize is the size of the blocks of an item of size bytes: the same on
// every device.
func blockSize(size int64) int64 {
	b := int64(minBlock)
	for b < maxBlock && size > b*maxBlocks {
		b *= 2
	}
	return b
}

func blockCount(size int64) int64 {
	b := blockSize(size)
	return (size + b - 1) / b
}

// Record is what the devices tell each other of an item: all but its bytes.
type Record struct {
	Key      string  `json:"key"`
	Version  Version `json:"version"`
	Deleted  bool    `json:"deleted,omitempty"`
	Size     int64   `json:"size,omitempty"`
	Meta     string  `json:"meta,omitempty"`
	Modified int64   `json:"modified"`         // Unix milliseconds
	Blocks   []byte  `json:"blocks,omitempty"` // the blocks' SHA-256, one after another
	Seq      uint64  `json:"seq"`              // where it is in its device's index
	By       string  `json:"by"`               // Signed.By
	Signer   []byte  `json:"signer"`           // Signed.Signer
	Sig      []byte  `json:"sig"`              // Signed.Sig
}

// id names the content ("" for a deleted one): records with one id are of
// the same bytes and meta.
func (r *Record) id() string {
	if r.Deleted {
		return ""
	}
	h := sha256.New()
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(r.Size)))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(r.Meta))))
	io.WriteString(h, r.Meta)
	h.Write(r.Blocks)
	return hex.EncodeToString(h.Sum(nil))
}

func (r *Record) block(i int64) []byte { return r.Blocks[i*hashSize : (i+1)*hashSize] }

// blockAt is where block i is and how long.
func (r *Record) blockAt(i int64) (off, n int64) {
	b := blockSize(r.Size)
	return i * b, min(b, r.Size-i*b)
}

// check is of a record another device sent.
func (r *Record) check(n *Node, collection string) error {
	if err := checkItem(Item{Key: r.Key, Meta: r.Meta, Size: r.Size}); err != nil {
		return err
	}
	if len(r.Version) == 0 {
		return errors.New("a record with no version")
	}
	for _, n := range r.Version {
		if n > 1<<53 {
			return errors.New("a version's number out of range")
		}
	}
	if r.Deleted && (r.Size != 0 || r.Meta != "" || len(r.Blocks) != 0) ||
		int64(len(r.Blocks)) != blockCount(r.Size)*hashSize {
		return errors.New("a record's blocks are not of its size")
	}
	return r.change(collection).check(n)
}

// checkItem: what is not UTF-8 would be another one in the journal, that is
// JSON, and its signature would not match.
func checkItem(it Item) error {
	if it.Key == "" || len(it.Key) > maxKey || len(it.Meta) > maxMeta || !utf8.ValidString(it.Key) || !utf8.ValidString(it.Meta) || it.Size < 0 || it.Size > maxSize {
		return ErrRefused
	}
	return nil
}

// rank orders the sides of a conflict, the same on every device: the higher
// one wins. What was changed wins over what was deleted, then what is known to
// have been changed over what was only found, then the later one.
func rank(a, b *Record) int {
	if a.Deleted != b.Deleted {
		if a.Deleted {
			return -1
		}
		return 1
	}
	if f := a.Version.justFound(); f != b.Version.justFound() {
		if f {
			return -1
		}
		return 1
	}
	return cmp.Or(cmp.Compare(a.Modified, b.Modified), cmp.Compare(a.id(), b.id()))
}

// hashBlocks reads size bytes and gives their blocks' hashes.
func hashBlocks(r io.Reader, size int64) ([]byte, error) {
	var out []byte
	h := sha256.New()
	for i := range blockCount(size) {
		n := min(blockSize(size), size-i*blockSize(size))
		h.Reset()
		if _, err := io.CopyN(h, r, n); err != nil {
			return nil, err
		}
		out = h.Sum(out)
	}
	return out, nil
}
