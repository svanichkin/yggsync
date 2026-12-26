package yggsync

import (
	"cmp"
	"crypto/ed25519"
	"encoding/binary"
	"errors"
	"maps"
	"slices"
)

// Signed is a change as the device that made it signed it: no device it
// goes through can alter it. Nor can one make a change in another's name,
// where that device signs with its node's key (Config.Key); where it does
// not, one that rests on another device's word is marked (Event.Told).
type Signed struct {
	Collection string  `json:"collection"`
	Key        string  `json:"key"`
	Version    Version `json:"version"`
	Deleted    bool    `json:"deleted,omitempty"`
	ID         string  `json:"id,omitempty"` // the content's: of its size, meta and hashes
	Modified   int64   `json:"modified"`
	// Of are the IDs of the two contents this one is the answer to, if it is one.
	Of     [2]string `json:"of,omitzero"`
	By     string    `json:"by"`     // the device's address
	Signer []byte    `json:"signer"` // its public key
	Sig    []byte    `json:"sig"`
}

func (s *Signed) message() []byte {
	b := []byte("yggsync change 1\n")
	str := func(s string) {
		b = binary.BigEndian.AppendUint32(b, uint32(len(s)))
		b = append(b, s...)
	}
	str(s.By)
	str(s.Collection)
	str(s.Key)
	b = binary.BigEndian.AppendUint32(b, uint32(len(s.Version)))
	for _, d := range slices.SortedFunc(maps.Keys(s.Version), cmp.Compare[string]) {
		str(d)
		b = binary.BigEndian.AppendUint64(b, s.Version[d])
	}
	if s.Deleted {
		str("deleted")
	} else {
		str(s.ID)
	}
	b = binary.BigEndian.AppendUint64(b, uint64(s.Modified))
	if s.Of[0] != "" {
		str(s.Of[0])
		str(s.Of[1])
	}
	return b
}

// check is that the device it names made it.
func (s *Signed) check(n *Node) error {
	if !s.signed() || !n.signs(s.By, s.Signer) {
		return errors.New("a change not signed by its device")
	}
	return nil
}

func (s *Signed) signed() bool {
	return len(s.Signer) == ed25519.PublicKeySize && ed25519.Verify(s.Signer, s.message(), s.Sig)
}

// change is r as it is signed.
func (r *Record) change(collection string) *Signed {
	return &Signed{
		Collection: collection, Key: r.Key, Version: r.Version, Deleted: r.Deleted, ID: r.id(),
		Modified: r.Modified, Of: r.Of, By: r.By, Signer: r.Signer, Sig: r.Sig,
	}
}
