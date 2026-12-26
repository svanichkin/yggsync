package kv

import (
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/solve"
	"github.com/svanichkin/yggsync/sourcetest"
)

// back has the store be there again, with these values.
func (a *app) back(vals map[string]string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.vals, a.err = vals, nil
}

// A store that was away and has nothing in it when it is back is lost, just as one that
// has nothing in it at the start: whoever sees it first.
func TestBackEmpty(t *testing.T) {
	old, none := map[string]string{"k": "1", "l": "2"}, map[string]string{}
	no := fmt.Errorf("no disk: %w", yggsync.ErrAway)
	for name, c := range map[string]struct {
		back func(t *testing.T, a *shared)
		want map[string]string
	}{
		"opened again": {func(t *testing.T, a *shared) {
			_ = a.Close()
			a.back(map[string]string{})
			*a = share(t, a.n, a.app, Options{})
		}, old},
		"a Scan": {func(t *testing.T, a *shared) {
			a.back(map[string]string{})
			must(t, a.Scan(t.Context()))
		}, old},
		"told of": {func(t *testing.T, a *shared) {
			a.back(map[string]string{})
			a.Changed("k", "l")
			eventually(t, "away still", func() bool { return !a.n.Waiting("test") })
		}, old},
		"by itself": {func(t *testing.T, a *shared) {
			a.Changed("k")
			time.Sleep(20 * time.Millisecond)
			a.back(map[string]string{})
			eventually(t, "away still", func() bool { return !a.n.Waiting("test") })
		}, old},
		"asked by the core": {func(t *testing.T, a *shared) {
			a.back(map[string]string{})
			if a.n.Changed(t.Context(), "test", "k", "l") == nil || len(a.n.Items("test")) != 2 {
				t.Fatal("taken for deleted")
			}
			must(t, a.Scan(t.Context()))
		}, old},
		"one told of as deleted": {func(t *testing.T, a *shared) {
			a.Deleted("k")
			a.back(map[string]string{})
			must(t, a.Scan(t.Context()))
		}, old},
		"all told of as deleted": {func(t *testing.T, a *shared) {
			a.Deleted("k", "l")
			a.back(map[string]string{})
			must(t, a.Scan(t.Context()))
		}, none},
		"with something in it": {func(t *testing.T, a *shared) {
			a.back(map[string]string{"k": "1"})
			must(t, a.Scan(t.Context()))
		}, map[string]string{"k": "1"}},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := two(t, Options{})
			a.put(t, "k", "1")
			b.put(t, "l", "2")
			meet(t, a, b)
			a.fail(no)
			if a.Scan(t.Context()) == nil || !a.n.Waiting("test") {
				t.Fatal("not away")
			}
			c.back(t, &a)
			meet(t, a, b)
			want(t, a, c.want)
			want(t, b, c.want)
			a.put(t, "m", "3") // and it goes on
			meet(t, a, b)
			if b.all()["m"] != "3" {
				t.Fatal(b.all())
			}
		})
	}
}

// Seen to be away by the app alone, or by Conflicts, it is the same.
func TestAwayUnseen(t *testing.T) {
	for name, see := range map[string]func(a shared){
		"Away": func(a shared) { a.Away() },
		"Conflicts": func(a shared) {
			a.fail(yggsync.ErrAway)
			_, _ = a.Conflicts()
		},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := two(t, Options{})
			a.put(t, "k", "1")
			meet(t, a, b)
			see(a)
			a.back(map[string]string{})
			must(t, a.Scan(t.Context()))
			meet(t, a, b)
			want(t, a, map[string]string{"k": "1"})
			want(t, b, map[string]string{"k": "1"})
		})
	}
}

// It is back empty with the other device in touch: that is told of nothing deleted.
func TestBackEmptyInTouch(t *testing.T) {
	a, b := two(t, Options{})
	a.put(t, "k", "1")
	meet(t, a, b)
	x, y := net.Pipe()
	sa, sb := a.n.Connect(t.Context(), x, b.n.Address()), b.n.Connect(t.Context(), y, a.n.Address())
	defer sa.Close()
	defer sb.Close()
	a.fail(yggsync.ErrAway)
	_ = a.Scan(t.Context())
	must(t, sa.Sync(t.Context()), sb.Sync(t.Context()))
	a.back(map[string]string{})
	must(t, sa.Sync(t.Context()), sb.Sync(t.Context()))
	want(t, b, map[string]string{"k": "1"})
	must(t, a.Scan(t.Context()), sa.Sync(t.Context()), sb.Sync(t.Context()))
	want(t, a, map[string]string{"k": "1"})
	want(t, b, map[string]string{"k": "1"})
}

// Away once more as it is looked through, it is not known still.
func TestAwayAsLookedAt(t *testing.T) {
	g := guard(newApp(), yggsync.ErrAway)
	gone, _ := g.there()
	g.away(yggsync.ErrAway)
	g.seen(gone)
	if _, no := g.there(); no == nil {
		t.Fatal("known")
	}
	gone, _ = g.there()
	g.seen(gone)
	if _, no := g.there(); no != nil {
		t.Fatal(no)
	}
}

// What is told of as deleted, and is being looked at just now, is deleted, not lost.
func TestDeletedAsLookedAt(t *testing.T) {
	a := share(t, sourcetest.Node(t, "a"), newApp(), Options{})
	a.put(t, "k", "1")
	s := &Store{node: a.n, name: "test", looking: map[string]bool{"k": true}}
	must(t, s.lost(0))
	s.looking["k"] = false
	if err := s.lost(0); !errors.Is(err, yggsync.ErrLost) {
		t.Fatal(err)
	}
}

// Back just before Close, the store is looked at, and nothing is left for the next time.
func TestBackBeforeClose(t *testing.T) {
	first := solve.First
	t.Cleanup(func() { solve.First = first })
	solve.First = time.Hour // not by itself
	a, b := two(t, Options{})
	a.put(t, "k", "1")
	a.fail(yggsync.ErrAway)
	a.Changed("k")
	eventually(t, "not away", func() bool { return a.n.Waiting("test") })
	time.Sleep(20 * time.Millisecond)
	a.back(map[string]string{"k": "2"})
	must(t, a.Close())
	a = share(t, a.n, a.app, Options{})
	meet(t, a, b)
	want(t, b, map[string]string{"k": "2"})
}
