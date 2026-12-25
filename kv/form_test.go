package kv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/sourcetest"
)

// upper is a Form: "k" and "value" here, "K.txt" and "<value>" there.
func upper() *Form {
	return &Form{
		Name: func(k string) string {
			if strings.HasPrefix(k, "own ") || strings.Contains(k, "(") {
				return ""
			}
			if k == "wrong" {
				return "RIGHT.txt"
			}
			return strings.ToUpper(k) + ".txt"
		},
		Key: func(n string) string {
			k, ok := strings.CutSuffix(n, ".txt")
			if !ok {
				return ""
			}
			return strings.ToLower(k)
		},
		Encode: func(_ string, v []byte) ([]byte, error) {
			if bytes.Contains(v, []byte("!")) {
				return nil, errors.New("no such value")
			}
			return []byte("<" + strings.ReplaceAll(string(v), "?", "") + ">"), nil
		},
		Decode: func(_ string, v []byte) ([]byte, error) {
			if len(v) < 2 || v[0] != '<' {
				return nil, errors.New("not of the kind")
			}
			return bytes.TrimSuffix(v[1:], []byte(">")), nil
		},
	}
}

func TestForm(t *testing.T) {
	x, y := sourcetest.Node(t, "a"), sourcetest.Node(t, "b")
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	a, b := share(t, x, newApp(), Options{Form: upper()}), share(t, y, newApp(), Options{})
	a.put(t, "k", "v")
	a.put(t, "own k", "stays")
	b.put(t, "L.txt", "<l>")
	b.put(t, "bad.txt", "<x>") // not a name of the Form's: it would be BAD.txt
	b.put(t, "BAD.txt", "x")
	b.put(t, "HALF.txt", "<half")
	b.put(t, "photo", "p")
	meet(t, a, b)
	want(t, a, map[string]string{"k": "v", "own k": "stays", "l": "l"})
	if got := b.all(); got["K.txt"] != "<v>" || len(got) != 6 {
		t.Fatal(got)
	}
	// Told of by its own key; and what is not to be synced, not looked at.
	must(t, a.Set("k", []byte("2")), a.Set("own k", []byte("2")))
	a.Changed("k", "own k", "wrong")
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		meet(t, a, b)
		if b.all()["K.txt"] == "<2>" {
			break
		}
		if time.Now().After(end) {
			t.Fatal(b.all())
		}
	}
	// One that cannot be told in the form is told of, and is not deleted there.
	for _, v := range []string{"no!", "what?"} {
		must(t, a.Set("k", []byte(v)))
		if err := a.Scan(t.Context()); !errors.Is(err, yggsync.ErrRefused) || errors.Is(err, ErrForm) != (v == "what?") {
			t.Fatal(err)
		}
	}
	must(t, a.Set("wrong", []byte("v")))
	if err := a.Scan(t.Context()); !errors.Is(err, ErrForm) {
		t.Fatal(err)
	}
	meet(t, a, b)
	if b.all()["K.txt"] != "<2>" || len(b.all()) != 6 {
		t.Fatal(b.all())
	}
	must(t, a.Delete("wrong"))
	a.put(t, "k", "3")
	b.del(t, "L.txt")
	meet(t, a, b)
	want(t, a, map[string]string{"k": "3", "own k": "2"})
}

// An Encode that gives another each time would be a change at each look.
func TestFormUnsteady(t *testing.T) {
	n := 0
	f := &Form{Encode: func(_ string, v []byte) ([]byte, error) { n++; return fmt.Appendf(nil, "%d|%s", n, v), nil },
		Decode: func(_ string, v []byte) ([]byte, error) { _, v, _ = bytes.Cut(v, []byte("|")); return v, nil }}
	s := share(t, sourcetest.Node(t, "a"), newApp(), Options{Form: f})
	must(t, s.Set("k", []byte("v")))
	if err := s.Scan(t.Context()); !errors.Is(err, ErrForm) {
		t.Fatal(err)
	}
}

// In a Form with no key for a copy, what was to be beside waits for an answer.
func TestFormNoCopy(t *testing.T) {
	a, b := two(t, Options{Conflict: KeepBoth, Form: upper()})
	apart(t, a, b)
	w := waiting(t, b)
	if len(w) != 1 || w[0].Key != "k" || string(w[0].Earlier) != "earlier" || a.all()["k"] != "later" {
		t.Fatal(w, a.all())
	}
	if err := b.Resolve(w[0], Both); err == nil {
		t.Fatal("put beside, at no key")
	}
	if err := b.Resolve(w[0], Value([]byte("no!"))); !errors.Is(err, yggsync.ErrRefused) {
		t.Fatal(err)
	}
	if err := b.Resolve(w[0], Value(bytes.Repeat([]byte("x"), MaxValue))); !errors.Is(err, yggsync.ErrRefused) {
		t.Fatal(err)
	}
	must(t, b.Resolve(w[0], Earlier))
	meet(t, a, b)
	want(t, a, map[string]string{"k": "earlier"})
	want(t, b, map[string]string{"k": "earlier"})
}

// Merge and Rule see the app's own values and keys.
func TestFormMerge(t *testing.T) {
	a, b := two(t, Options{Form: upper(), Merge: func(key string, base, x, y []byte) ([]byte, error) {
		if key == "odd" {
			return []byte("!"), nil // cannot be told in the form: as if there were no Merge
		}
		return fmt.Appendf(nil, "%s:%s|%s|%s", key, base, x, y), nil
	}, Rule: func(key string) Conflict {
		if key == "odd" {
			return Ask
		}
		return Newest
	}})
	for _, k := range []string{"k", "odd"} {
		a.put(t, k, "0")
	}
	meet(t, a, b)
	for _, k := range []string{"k", "odd"} {
		a.put(t, k, "1")
		time.Sleep(3 * time.Millisecond)
		b.put(t, k, "2")
	}
	meet(t, a, b)
	if a.all()["k"] != "k:0|1|2" || a.all()["odd"] != "2" || !maps.Equal(a.all(), b.all()) || len(waiting(t, a)) != 1 {
		t.Fatal(a.all(), b.all())
	}
}

// broken is a store whose calls fail now and then.
type broken struct {
	timed
	mu  *sync.Mutex
	r   *rand.Rand
	one *int
}

func (s broken) next() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if *s.one == 0 || s.r.IntN(*s.one) != 0 {
		return nil
	}
	return []error{errors.New("locked"), yggsync.ErrAway}[s.r.IntN(2)]
}

func (s broken) Get(k string) ([]byte, bool, error) {
	if err := s.next(); err != nil {
		return nil, false, err
	}
	return s.timed.Get(k)
}

func (s broken) Keys() ([]string, error) {
	if err := s.next(); err != nil {
		return nil, err
	}
	return s.timed.Keys()
}

func (s broken) Delete(k string) error {
	if err := s.next(); err != nil {
		return err
	}
	return s.timed.Delete(k)
}

func (s broken) Modified(k string) (time.Time, error) {
	if err := s.next(); err != nil {
		return time.Time{}, err
	}
	return s.timed.Modified(k)
}

func (s broken) SetAt(k string, v []byte, at time.Time) error {
	if err := s.next(); err != nil {
		return err
	}
	return s.timed.SetAt(k, v, at)
}

// TestFaults: the store fails at any call: nothing is deleted by it, and when it
// is over the two are the same.
func TestFaults(t *testing.T) {
	runs := uint64(40)
	if testing.Short() {
		runs = 8
	}
	for seed := range runs {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 1))
			one := 0
			var mu sync.Mutex
			set := func(n int) { mu.Lock(); one = n; mu.Unlock() }
			opts := Options{Conflict: Conflict(seed % 3), Form: upper()}
			if seed%4 == 0 {
				opts.Resolver = func(_ context.Context, _ string, now, _ []byte) ([]byte, error) { return now, nil }
			}
			var ns []*yggsync.Node
			var ss []*Store
			var bs []broken
			for i := range 2 {
				ns = append(ns, sourcetest.Node(t, fmt.Sprint(i)))
				bs = append(bs, broken{newTimed(), &mu, rand.New(rand.NewPCG(seed, uint64(i))), &one})
				s, err := Share(ns[i], "test", bs[i], opts)
				must(t, err)
				t.Cleanup(func() { s.Close() })
				ss = append(ss, s)
			}
			must(t, ns[0].Add(ns[1].Address()), ns[1].Add(ns[0].Address()))
			keys := []string{"a", "b", "c"}
			for step := range 40 {
				set(4 + r.IntN(20))
				i, k := r.IntN(2), keys[r.IntN(3)]
				if r.IntN(4) == 0 {
					_ = bs[i].app.Delete(k)
				} else {
					must(t, bs[i].timed.SetAt(k, fmt.Append(nil, step), time.Now()))
				}
				ss[i].Changed(k)
				_ = ss[i].Scan(t.Context())
				trySync(ns[0], ns[1])
				if all, err := ss[i].Conflicts(); err == nil && len(all) > 0 {
					_ = ss[i].Resolve(all[0], []Answer{Later, Earlier, Value([]byte("mine"))}[r.IntN(3)])
				}
			}
			set(0)
			for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				ok := true
				for _, s := range ss {
					ok = s.Scan(t.Context()) == nil && ok
				}
				trySync(ns[0], ns[1])
				trySync(ns[1], ns[0])
				if ok && maps.Equal(bs[0].all(), bs[1].all()) {
					break
				}
				if time.Now().After(end) {
					t.Fatal(bs[0].all(), bs[1].all())
				}
			}
			for _, n := range ns {
				must(t, n.Verify(t.Context()))
			}
		})
	}
}

func trySync(a, b *yggsync.Node) {
	x, y := net.Pipe()
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
	defer stop()
	sa, sb := a.Connect(ctx, x, b.Address()), b.Connect(ctx, y, a.Address())
	defer sa.Close()
	defer sb.Close()
	_ = sa.Sync(ctx)
	_ = sb.Pull(ctx)
}
