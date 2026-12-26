package kv

import (
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/sourcetest"
)

// unseen is a, with "k" and "l" that b has too, closed before the core could look at
// what tell told of.
func unseen(t *testing.T, tell func(a shared)) (a, b shared) {
	t.Helper()
	a, b = two(t, Options{})
	a.put(t, "k", "old")
	a.put(t, "l", "old")
	sourcetest.Exchange(t, a.n, b.n)
	a.fail(yggsync.ErrAway)
	tell(a)
	if err := a.Close(); !errors.Is(err, yggsync.ErrAway) {
		t.Fatal(err)
	}
	a.fail(nil)
	return a, b
}

// A store with nothing in it is one whose keys were deleted only if all were told of
// as deleted, and by the last word on each: else it is lost, and nothing is deleted
// anywhere.
func TestLostWithChangesUnseen(t *testing.T) {
	old := map[string]string{"k": "old", "l": "old"}
	for name, c := range map[string]struct {
		tell func(a shared)
		want map[string]string
	}{
		"changed":              {func(a shared) { a.Changed("k", "l") }, old},
		"one deleted":          {func(a shared) { a.Deleted("k"); a.Changed("l") }, old},
		"one not told of":      {func(a shared) { a.Deleted("k") }, old},
		"deleted":              {func(a shared) { a.Deleted("k", "l") }, map[string]string{}},
		"changed, and deleted": {func(a shared) { a.Changed("k", "l"); a.Deleted("k", "l") }, map[string]string{}},
		"deleted, and set":     {func(a shared) { a.Deleted("k", "l"); a.Changed("k") }, old},
		"set after a look": {func(a shared) {
			a.Deleted("k", "l")
			for end := time.Now().Add(5 * time.Second); !noted(a) && time.Now().Before(end); time.Sleep(time.Millisecond) {
			}
			a.Changed("k")
		}, old},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := unseen(t, c.tell)
			x := share(t, a.n, newApp(), Options{})
			sourcetest.Exchange(t, a.n, b.n)
			want(t, x, c.want)
			want(t, b, c.want)
		})
	}
}

func noted(a shared) bool {
	_, err := os.Stat(toldFile(a.n, "test"))
	return err == nil
}

// The file that says what was deleted is damaged: of a store with nothing in it that
// is an error, and the file stays; of any other it is not needed.
func TestToldDamaged(t *testing.T) {
	for _, bad := range []string{`{"k":tr`, "", "null", "{}", `["k","l"]`} {
		a, b := unseen(t, func(a shared) { a.Deleted("k", "l") })
		file := toldFile(a.n, "test")
		must(t, os.WriteFile(file, []byte(bad), 0o600))
		for range 2 {
			if _, err := Share(a.n, "test", newApp(), Options{}); err == nil || !strings.Contains(err.Error(), file) {
				t.Fatal(bad, err)
			}
			if got, err := os.ReadFile(file); err != nil || string(got) != bad {
				t.Fatal("the file is not as it was: ", string(got), err)
			}
		}
		full := newApp()
		must(t, full.Set("l", []byte("old")))
		x := share(t, a.n, full, Options{})
		sourcetest.Exchange(t, a.n, b.n)
		want(t, x, map[string]string{"l": "old"})
		want(t, b, map[string]string{"l": "old"})
		if noted(a) {
			t.Fatal("the file is there still")
		}
		// And the app may say that it was lost.
		must(t, x.Close(), os.WriteFile(file, []byte(bad), 0o600))
		x = share(t, a.n, newApp(), Options{Anew: true})
		sourcetest.Exchange(t, a.n, b.n)
		want(t, x, map[string]string{"l": "old"})
		must(t, x.Close())
	}
}

// Once the store is back, what was told of goes to the others with no Scan of the app's.
func TestBackAndSent(t *testing.T) {
	a, b := two(t, Options{})
	a.put(t, "k", "old")
	a.put(t, "l", "old")
	sourcetest.Exchange(t, a.n, b.n)
	must(t, a.Delete("k"), a.Set("l", []byte("new"))) // of this one nothing is told
	a.fail(yggsync.ErrAway)
	a.Deleted("k")
	soon := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal(what)
			}
		}
	}
	soon("not away", func() bool { return a.n.Waiting("test") })
	a.fail(nil)
	soon("away still", func() bool { return len(a.n.Items("test")) == 1 && !a.n.Waiting("test") })
	soon("not sent", func() bool {
		sourcetest.Exchange(t, a.n, b.n)
		return len(b.all()) == 1 && b.all()["l"] == "new"
	})
}

// unlisted is an app's store whose Keys alone fail.
type unlisted struct {
	*app
	bad atomic.Bool
}

func (s *unlisted) Keys() ([]string, error) {
	if s.bad.Load() {
		return nil, yggsync.ErrAway
	}
	return s.app.Keys()
}

// It is tried again until the whole of the store was seen: before that nothing of it is
// believed, for it may have lost all.
func TestBackInPart(t *testing.T) {
	n := sourcetest.Node(t, "a")
	u := &unlisted{app: newApp()}
	s, err := Share(n, "test", u, Options{})
	must(t, err)
	defer s.Close()
	u.app.fail(yggsync.ErrAway)
	u.bad.Store(true)
	s.Changed("k")
	soon := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal(what)
			}
		}
	}
	soon("not away", func() bool { return n.Waiting("test") })
	u.app.fail(nil)
	must(t, u.Set("k", []byte("1")))
	s.Changed("k")
	time.Sleep(50 * time.Millisecond)
	if !n.Waiting("test") || len(n.Items("test")) != 0 {
		t.Fatal("believed: ", n.Items("test"))
	}
	u.bad.Store(false)
	soon("away still", func() bool { return !n.Waiting("test") && len(n.Items("test")) == 1 })
}

// What is told of while the core looks is the last word.
func TestToldMeanwhile(t *testing.T) {
	s := &Store{left: map[string]bool{"set": false}}
	s.leave(map[string]bool{"set": true, "gone": true})
	if s.left["set"] || !s.left["gone"] {
		t.Fatal(s.left)
	}
}
