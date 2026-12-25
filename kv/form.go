package kv

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/svanichkin/yggsync"
)

// Form is how the values look on the way, where the other devices keep them in
// another way: rows of a database here, files of a folder there. The app sees
// its own values and keys everywhere (Resolver, Merge, Conflicts), the core and the
// others, Config.OnChange and OnError too, those of the Form.
//
//	kv.Form{
//		Name:   func(id string) string { return id + ".json" },
//		Key:    func(name string) string { … "" if it is not of the kind … },
//		Encode: rowToJSON,
//		Decode: jsonToRow,
//	}
//
// There and back is to give the same, byte for byte: Decode(Encode(value)) the
// value, Encode(Decode(data)) the data. Else what one device rewrites the other
// would rewrite again, for ever, and what the form has no place for would be
// lost. It is looked at each time: one that does not is not synced, and told to
// Config.OnError (ErrForm).
//
// A collection has one Form for good: another one is for another name.
type Form struct {
	// Encode makes of the app's value what the others get; Decode the
	// other way round. nil: as it is. An error is of this value alone.
	Encode func(key string, value []byte) ([]byte, error)
	Decode func(key string, data []byte) ([]byte, error)
	// Name is the key the others know the app's key by, Key the other way
	// round; "": it is not synced. nil: the same.
	Name func(key string) string
	Key  func(name string) string
}

// ErrForm: a value is not the same after Encode and Decode, or after Decode and
// Encode; or a key after Name and Key.
var ErrForm = errors.New("kv: there and back gives another")

// whole is f with nothing nil.
func (f Form) whole() Form {
	same := func(_ string, b []byte) ([]byte, error) { return b, nil }
	if f.Encode == nil {
		f.Encode = same
	}
	if f.Decode == nil {
		f.Decode = same
	}
	if f.Name == nil {
		f.Name = func(k string) string { return k }
	}
	if f.Key == nil {
		f.Key = func(k string) string { return k }
	}
	return f
}

func refused(what error, key string) error {
	return fmt.Errorf("%w: %w: %q", yggsync.ErrRefused, what, key)
}

// wrapped is a key that waits (Prefix), to be named by the key it is of.
func wrapped(key string) (before, of string) {
	if IsConflict(key) {
		if i := strings.IndexByte(key[len(Prefix):], '/'); i >= 0 {
			i += len(Prefix) + 1
			return key[:i], key[i:]
		}
	}
	return "", key
}

// name is the name of the app's key.
func (f Form) name(key string) (string, error) {
	before, of := wrapped(key)
	n := f.Name(of)
	if n == "" {
		return "", yggsync.ErrIgnored
	}
	if f.Key(n) != of || before == "" && IsConflict(n) {
		return "", refused(ErrForm, of)
	}
	return before + n, nil
}

// key is the app's key of a name.
func (f Form) key(name string) (string, error) {
	if k, bad := strings.CutPrefix(name, noName); bad {
		return "", refused(ErrForm, k)
	}
	before, of := wrapped(name)
	k := f.Key(of)
	if k == "" {
		return "", yggsync.ErrIgnored
	}
	if f.Name(k) != of || before == "" && IsConflict(k) {
		return "", refused(ErrForm, of)
	}
	return before + k, nil
}

func through(to, back func(string, []byte) ([]byte, error), key string, b []byte) ([]byte, error) {
	_, of := wrapped(key)
	out, err := to(of, bytes.Clone(b))
	if err != nil {
		return nil, refused(err, of)
	}
	again, err := back(of, bytes.Clone(out))
	if err != nil {
		return nil, refused(err, of)
	}
	if !bytes.Equal(again, b) {
		return nil, refused(ErrForm, of)
	}
	return out, nil
}

func (f Form) encode(key string, value []byte) ([]byte, error) {
	out, err := through(f.Encode, f.Decode, key, value)
	if err != nil {
		return nil, err
	}
	// The same twice, or each look would find a change.
	_, of := wrapped(key)
	if twice, err := f.Encode(of, bytes.Clone(value)); err != nil || !bytes.Equal(twice, out) {
		return nil, refused(ErrForm, of)
	}
	return out, nil
}

func (f Form) decode(key string, data []byte) ([]byte, error) {
	return through(f.Decode, f.Encode, key, data)
}

// beside is the name a value is kept at beside its own, "" if there can be none.
func (f Form) beside(name string, at int64) string {
	k, err := f.key(name)
	if err != nil {
		return ""
	}
	n, err := f.name(beside(k, at))
	if err != nil {
		return ""
	}
	return n
}

// merge is an app's Merge, of values, as the core calls it.
func (f Form) merge(m func(string, []byte, []byte, []byte) ([]byte, error)) func(string, []byte, []byte, []byte) ([]byte, error) {
	if m == nil {
		return nil
	}
	return func(name string, base, earlier, later []byte) ([]byte, error) {
		k, err := f.key(name)
		if err != nil {
			return nil, err
		}
		var in [3][]byte
		for i, b := range [][]byte{base, earlier, later} {
			if b == nil { // no base is known
				continue
			}
			if in[i], err = f.decode(k, b); err != nil {
				return nil, err
			}
		}
		out, err := m(k, in[0], in[1], in[2])
		if err != nil {
			return nil, err
		}
		return f.encode(k, out)
	}
}

// formed is the app's store in the form of the others.
type formed struct {
	KV
	form Form
}

func (s formed) Get(name string) ([]byte, bool, error) {
	k, err := s.form.key(name)
	if err != nil {
		return nil, false, err
	}
	v, ok, err := s.KV.Get(k)
	if err != nil || !ok {
		return nil, false, err
	}
	b, err := s.form.encode(k, v)
	return b, err == nil, err
}

func (s formed) decoded(name string, data []byte) (key string, value []byte, err error) {
	if key, err = s.form.key(name); err == nil {
		value, err = s.form.decode(key, data)
	}
	return key, value, err
}

func (s formed) Set(name string, data []byte) error {
	k, v, err := s.decoded(name, data)
	if err != nil {
		return err
	}
	return s.KV.Set(k, v)
}

func (s formed) Delete(name string) error {
	k, err := s.form.key(name)
	if err != nil {
		return err
	}
	return s.KV.Delete(k)
}

// noName begins what stands for a key with no right name: the core looks at it,
// and is told what is wrong (key).
const noName = "\x00"

// Keys leaves out those not synced.
func (s formed) Keys() ([]string, error) {
	keys, err := s.KV.Keys()
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		n, err := s.form.name(k)
		if errors.Is(err, yggsync.ErrIgnored) {
			continue
		}
		if err != nil {
			n = noName + k
		}
		out = append(out, n)
	}
	return out, nil
}

// formedTimed is formed of a Timed.
type formedTimed struct {
	formed
	timed Timed
}

func (s formedTimed) Modified(name string) (time.Time, error) {
	k, err := s.form.key(name)
	if err != nil {
		return time.Time{}, err
	}
	return s.timed.Modified(k)
}

func (s formedTimed) SetAt(name string, data []byte, at time.Time) error {
	k, v, err := s.decoded(name, data)
	if err != nil {
		return err
	}
	return s.timed.SetAt(k, v, at)
}
