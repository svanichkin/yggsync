package yggsync

import (
	"bytes"
	"cmp"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/svanichkin/yggsync/internal/disk"
)

// self is what the node keeps of itself and the others, in device.json.
type self struct {
	Address string             `json:"address"`
	Key     []byte             `json:"key,omitempty"` // the seed of the key made here
	Devices []string           `json:"devices"`
	Keys    map[string][]known `json:"keys"` // by address
	// Forgotten are the collections given up (Forget) that the journal has yet.
	Forgotten []string `json:"forgotten,omitempty"`
	// Lost: the file was gone, or not whole, and the devices with it. Until the app says which
	// they are (SetDevices), nobody knows whom the history waits for.
	Lost bool `json:"lost,omitempty"`
}

var errLost = errors.New("device.json was gone or damaged, and the list of the devices with it: until all of it is given again (SetDevices) no history is trimmed")

// ErrKeyLost is Open's: Config.Dir has the history of a device, and not the key
// it signed with: device.json is gone, or Config.Key was given before and is not
// now. Nothing was changed: put the file back, or give the key. Without them this
// is another device from now on: open it in a new folder.
var ErrKeyLost = errors.New("yggsync: the key of this device is gone")

// used is whether a node was here before.
func used(dir string) bool {
	if fi, err := os.Stat(filepath.Join(dir, "journal.jsonl")); err == nil && fi.Size() > 0 {
		return true
	}
	files, _ := os.ReadDir(filepath.Join(dir, "index"))
	return len(files) > 0
}

// known is a key a device signs with.
type known struct {
	Key []byte `json:"key"`
	Met bool   `json:"met,omitempty"` // it said so itself, from its own address
	// From is the device that told of it, if not itself.
	From string `json:"from,omitempty"`
}

const (
	maxKeys = 16   // of one device, that another tells of: it made itself anew so many times
	maxTold = 1024 // of all, that one device tells of
	maxMet  = 64   // of one device, that it said itself
)

func loadSelf(dir string) (self, error) {
	s := self{Keys: map[string][]known{}}
	b, err := os.ReadFile(filepath.Join(dir, "device.json"))
	if errors.Is(err, fs.ErrNotExist) { // the first time, or lost
		s.Lost = used(dir)
		return s, nil
	}
	if err == nil {
		err = json.Unmarshal(b, &s)
	}
	if err != nil {
		return s, fmt.Errorf("yggsync: device.json: %w", err)
	}
	if s.Keys == nil {
		s.Keys = map[string][]known{}
	}
	if s.Address == "" || s.Devices == nil { // whole it has both, if of no device
		s.Lost = used(dir)
	}
	return s, nil
}

// ErrClosed: the Node was closed (Close). Its folder may be another's by now.
var ErrClosed = errors.New("yggsync: the node is closed")

func (n *Node) saveLocked() error {
	if n.closed {
		return ErrClosed
	}
	return n.writeLocked()
}

func (n *Node) writeLocked() error {
	n.self.Devices = slices.AppendSeq([]string{}, maps.Keys(n.devices)) // [] for none
	slices.Sort(n.self.Devices)
	b, err := json.MarshalIndent(n.self, "", "\t")
	if err != nil {
		return err
	}
	n.unsaved = true
	if err := disk.Write(filepath.Join(n.cfg.Dir, "device.json"), b); err != nil {
		return err
	}
	n.unsaved = false
	return nil
}

// savedLocked is saveLocked, if it failed the last time.
func (n *Node) savedLocked() error {
	if !n.unsaved {
		return nil
	}
	return n.saveLocked()
}

// Add makes the device at that Yggdrasil address one of ours: from now on
// it is looked for and answered. It is remembered. Each device is to be told
// of all the others.
func (n *Node) Add(address string) error {
	a, err := n.other(address)
	if err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return ErrClosed
	}
	if n.devices[a] {
		return n.savedLocked()
	}
	was := n.unsaved
	n.devices[a] = true
	if err := n.saveLocked(); err != nil {
		delete(n.devices, a)
		n.unsaved = was
		return err
	}
	n.seek()
	return nil
}

// SetDevices makes these all the others there are, at once: those new are as
// after Add, those left out as after Remove. After an error those left out are
// strangers all the same, and none is added. When the list was lost with
// device.json (Config.OnError is told so), this alone has Trim work again: added
// one by one, those still to be added would miss what is forgotten meanwhile.
func (n *Node) SetDevices(addresses ...string) error {
	all := map[string]bool{}
	for _, address := range addresses {
		a, err := n.other(address)
		if err != nil {
			return err
		}
		all[a] = true
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return ErrClosed
	}
	was, lost, unsaved := n.devices, n.self.Lost, n.unsaved
	if maps.Equal(all, was) && !lost {
		return n.savedLocked()
	}
	stay := maps.Clone(was)
	maps.DeleteFunc(stay, func(a string, _ bool) bool { return !all[a] })
	n.devices, n.self.Lost = all, false
	err := n.saveLocked()
	if err != nil {
		n.devices, n.self.Lost, n.unsaved = stay, lost, unsaved || len(stay) != len(was)
	}
	for s := range n.sessions {
		if !n.devices[s.peer] {
			s.Close()
		}
	}
	n.seek()
	return err
}

// other is the address of another device, as it is kept.
func (n *Node) other(address string) (string, error) {
	a, ok := parse(address)
	if !ok {
		return "", fmt.Errorf("yggsync: %q is not a Yggdrasil address", address)
	}
	if a == n.address {
		return "", errors.New("yggsync: it is this device's own address")
	}
	return a, nil
}

// Remove makes it a stranger again: it gets nothing more, and no history
// waits for it. What it has, it keeps. After an error it is a stranger all the
// same, though not on the disk yet: that is tried again by Serve, by Close, and
// by another Remove, which is nil only when it is there.
func (n *Node) Remove(address string) error {
	a, ok := parse(address)
	if !ok {
		return fmt.Errorf("yggsync: %q is not a Yggdrasil address", address)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return ErrClosed
	}
	if !n.devices[a] {
		return n.savedLocked()
	}
	delete(n.devices, a)
	for s := range n.sessions {
		if s.peer == a {
			s.Close()
		}
	}
	return n.saveLocked()
}

// Devices are the addresses of the others.
func (n *Node) Devices() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Sorted(maps.Keys(n.devices))
}

func (n *Node) ours(address string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.devices[address]
}

// signs reports whether the device signs with key, as far as is known.
func (n *Node) signs(address string, key []byte) bool {
	ok, _ := n.knows(address, key)
	return ok
}

// met is whether that is known for certain: the address is made of that very
// key, or the device said so from it.
func (n *Node) met(address string, key []byte) bool {
	_, met := n.knows(address, key)
	return met
}

func (n *Node) knows(address string, key []byte) (ok, met bool) {
	if AddressOf(key) == address {
		return true, true
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, k := range n.self.Keys[address] {
		if bytes.Equal(k.Key, key) {
			return true, k.Met
		}
	}
	return false, false
}

// learn takes the device's key from itself. A device may have had several: made
// anew, it has a new one, and its changes of before go on being passed round. One
// that signs with its node's key has no other.
func (n *Node) learn(address string, key []byte) error {
	if len(key) != ed25519.PublicKeySize {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return ErrClosed
	}
	was := n.self.Keys[address]
	i := slices.IndexFunc(was, func(k known) bool { return bytes.Equal(k.Key, key) })
	if i >= 0 && was[i].Met {
		return n.savedLocked()
	}
	ks := slices.Clone(was)
	if i >= 0 {
		ks[i].Met, ks[i].From = true, ""
	} else {
		ks = append(ks, known{Key: key, Met: true})
	}
	met := 0
	for _, k := range ks {
		if k.Met {
			met++
		}
	}
	if met > maxMet { // it gives out keys: the first goes
		first := slices.IndexFunc(ks, func(k known) bool { return k.Met })
		ks = slices.Delete(ks, first, first+1)
	}
	n.self.Keys[address] = ks
	return n.saveLocked()
}

// keysOf are the keys these devices sign with, for one that may not know
// them.
func (n *Node) keysOf(addresses map[string]bool) map[string][][]byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := map[string][][]byte{}
	for a := range addresses {
		for _, k := range n.self.Keys[a] {
			out[a] = append(out[a], k.Key)
		}
	}
	return out
}

// learnAll takes from a peer the keys of other devices that these records and
// statements of the collection are signed with, and no more: each has to be of
// use at once.
func (n *Node) learnAll(peer string, all keys, collection string, rs []Record, ss []Seen) error {
	type pair struct{ by, key string }
	need := map[pair]bool{}
	want := func(by string, key []byte, signed func() bool) {
		p := pair{by, string(key)}
		if _, ok := parse(by); ok && len(key) == ed25519.PublicKeySize && !need[p] &&
			slices.ContainsFunc(all[by], func(k []byte) bool { return bytes.Equal(k, key) }) && !n.signs(by, key) && signed() {
			need[p] = true
		}
	}
	for i := range rs {
		want(rs[i].By, rs[i].Signer, func() bool { return rs[i].form() == nil && rs[i].change(collection).signed() })
	}
	for i := range ss {
		want(ss[i].Device, ss[i].Signer, func() bool { return ss[i].signed(collection) })
	}
	if len(need) == 0 {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return ErrClosed
	}
	told := 0 // by this peer: what one says leaves room for the others'
	for _, ks := range n.self.Keys {
		for _, k := range ks {
			if !k.Met && k.From == peer {
				told++
			}
		}
	}
	news := false
	for _, p := range slices.SortedFunc(maps.Keys(need), func(a, b pair) int { return cmp.Or(cmp.Compare(a.by, b.by), cmp.Compare(a.key, b.key)) }) {
		was, of := n.self.Keys[p.by], 0
		has := false
		for _, k := range was {
			has = has || string(k.Key) == p.key || AddressOf(k.Key) == p.by
			if !k.Met && k.From == peer {
				of++
			}
		}
		if has || of >= maxKeys || told >= maxTold {
			continue
		}
		n.self.Keys[p.by] = append(slices.Clone(was), known{Key: []byte(p.key), From: peer})
		told++
		news = true
	}
	if !news {
		return nil
	}
	return n.saveLocked()
}
