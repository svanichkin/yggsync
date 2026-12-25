package kv

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync/sourcetest"
)

// apart has one key be changed on both, b's later.
func apart(t *testing.T, a, b shared) {
	t.Helper()
	a.put(t, "k", "earlier")
	time.Sleep(3 * time.Millisecond)
	b.put(t, "k", "later")
	meet(t, a, b)
}

func meet(t *testing.T, a, b shared) {
	t.Helper()
	sourcetest.Exchange(t, a.n, b.n)
	sourcetest.Exchange(t, a.n, b.n)
}

func waiting(t *testing.T, s shared) []Unresolved {
	t.Helper()
	all, err := s.Conflicts()
	must(t, err)
	return all
}

func TestKeepBoth(t *testing.T) {
	a, b := two(t, Options{Conflict: KeepBoth})
	apart(t, a, b)
	if !maps.Equal(a.all(), b.all()) || len(a.all()) != 2 || a.all()["k"] != "later" {
		t.Fatal(a.all(), b.all())
	}
	for k, v := range a.all() {
		if k != "k" && (!strings.HasPrefix(k, "k (conflict 20") || v != "earlier") {
			t.Fatal(k, v)
		}
	}
}

func TestAsk(t *testing.T) {
	for name, c := range map[string]struct {
		answer Answer
		want   map[string]string
	}{
		"later": {Later, map[string]string{"k": "later"}}, "earlier": {Earlier, map[string]string{"k": "earlier"}},
		"value": {Value([]byte("mine")), map[string]string{"k": "mine"}}, "both": {Both, nil},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := two(t, Options{Conflict: Ask})
			apart(t, a, b)
			x, y := waiting(t, a), waiting(t, b)
			if len(x) != 1 || len(y) != 1 || x[0].Key != "k" || string(y[0].Earlier) != "earlier" || !x[0].At.Equal(y[0].At) || a.all()["k"] != "later" {
				t.Fatal(x, y, a.all())
			}
			must(t, a.Resolve(x[0], c.answer))
			if err := a.Resolve(x[0], c.answer); !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
			meet(t, a, b)
			if len(waiting(t, a))+len(waiting(t, b)) != 0 || !maps.Equal(a.all(), b.all()) {
				t.Fatal("resolved on one, it is on both: ", a.all(), b.all())
			}
			if c.want != nil {
				want(t, b, c.want)
			} else if len(b.all()) != 2 || b.all()["k"] != "later" {
				t.Fatal(b.all())
			}
		})
	}
}

func TestRule(t *testing.T) {
	a, b := two(t, Options{Conflict: Ask, Rule: func(key string) Conflict {
		if key == "k" {
			return Newest
		}
		return Ask
	}})
	apart(t, a, b)
	want(t, a, map[string]string{"k": "later"})
}

func solved(t *testing.T, ss ...shared) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(2 * time.Millisecond) {
		n := 0
		for _, s := range ss {
			n += len(waiting(t, s))
		}
		if n == 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatal("not resolved")
		}
	}
}

// TestResolver: on one device or on both, with other answers, it comes to one.
func TestResolver(t *testing.T) {
	by := func(who string) func(context.Context, string, []byte, []byte) ([]byte, error) {
		return func(_ context.Context, key string, now, earlier []byte) ([]byte, error) {
			return []byte(who + key + ":" + string(now) + "+" + string(earlier)), nil
		}
	}
	x, y := sourcetest.Node(t, "a"), sourcetest.Node(t, "b")
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	a, b := share(t, x, newApp(), Options{Resolver: by("a ")}), share(t, y, newApp(), Options{Conflict: Ask})
	apart(t, a, b)
	solved(t, a)
	time.Sleep(10 * time.Millisecond)
	meet(t, a, b)
	want(t, b, map[string]string{"k": "a k:later+earlier"})
	must(t, b.Close())
	b = share(t, y, b.app, Options{Resolver: by("b ")})
	for range 5 {
		apart(t, a, b)
		solved(t, a, b)
		time.Sleep(10 * time.Millisecond)
		meet(t, a, b)
		if len(waiting(t, a))+len(waiting(t, b)) != 0 || len(a.all()) != 1 || !maps.Equal(a.all(), b.all()) || !strings.HasSuffix(a.all()["k"], " k:later+earlier") {
			t.Fatal(a.all(), b.all())
		}
	}
}

// TestResolverSlow: what is changed as it thinks is not lost; an error leaves
// the two waiting.
func TestResolverSlow(t *testing.T) {
	var a shared
	var calls atomic.Int32
	opts := Options{Resolver: func(ctx context.Context, _ string, now, earlier []byte) ([]byte, error) {
		if calls.Add(1) == 1 {
			must(t, a.Set("k", []byte("changed meanwhile")))
		}
		if string(now) == "later" {
			return []byte("of the old one"), nil
		}
		return append(now, earlier...), nil
	}}
	x, y := sourcetest.Node(t, "a"), sourcetest.Node(t, "b")
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	b := share(t, y, newApp(), Options{Conflict: Ask})
	a = share(t, x, newApp(), opts)
	apart(t, a, b)
	solved(t, a)
	if a.all()["k"] != "changed meanwhileearlier" || calls.Load() != 2 {
		t.Fatal(a.all(), calls.Load())
	}
	a, b = two(t, Options{Resolver: func(context.Context, string, []byte, []byte) ([]byte, error) { return nil, errors.New("no idea") }})
	apart(t, a, b)
	time.Sleep(10 * time.Millisecond)
	if len(waiting(t, a)) != 1 || a.all()["k"] != "later" {
		t.Fatal(a.all())
	}
	must(t, a.Close(), b.Close()) // and does not go on trying
}
