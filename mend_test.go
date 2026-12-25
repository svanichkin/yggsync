package yggsync

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func (m *memory) damage(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it := m.items[key]
	it.data = bytes.Clone(it.data)
	it.data[len(it.data)/2] ^= 1
	m.items[key] = it
}

func TestMend(t *testing.T) {
	a, b, c := newDevice(t, "A", Options{}), newDevice(t, "B", Options{}), newDevice(t, "C", Options{})
	together(a, b, c)
	a.put("small", "small")
	a.put("big", noise(3<<20))
	a.put("other", "other")
	mustMeet(t, a, b)
	want := a.src.all()
	told := 0
	b.Node.cfg.OnError = func(_, key string, err error) {
		if errors.Is(err, ErrDamaged) {
			told++
		}
	}
	b.src.damage("small")
	b.src.damage("big")
	if err := b.Mend(context.Background(), 0); err != nil || told != 2 {
		t.Fatal(err, told)
	}
	if got := a.Copies("c", "small"); len(got) != 1 {
		t.Fatal(got) // it was not told yet
	}
	// Damaged bytes go to no one, and it is known after a new beginning too.
	b.restart()
	_, _ = meet(b, c, 0)
	for k, v := range c.src.all() {
		if v != want[k] {
			t.Fatal("damaged bytes are given on: ", k)
		}
	}
	top := b.collection("c").idx.seq
	mustMeet(t, a, b)
	if got := b.src.all(); got["small"] != want["small"] || got["big"] != want["big"] {
		t.Fatal("it is not mended")
	}
	if b.collection("c").idx.seq != top || len(b.collection("c").idx.lacks) != 0 {
		t.Fatal("mended, it is no news")
	}
	mustMeet(t, b, c)
	if err := errors.Join(b.Verify(context.Background()), b.Mend(context.Background(), 0)); err != nil {
		t.Fatal(err)
	}

	// Damaged, and then changed by the user: that is what counts.
	b.src.damage("other")
	if err := b.Mend(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	b.put("other", "changed")
	mustMeet(t, a, b)
	if a.src.all()["other"] != "|changed" || b.src.all()["other"] != "|changed" {
		t.Fatal(a.src.all()["other"], b.src.all()["other"])
	}
}

func TestMendSlowly(t *testing.T) {
	a := newDevice(t, "A", Options{})
	a.put("x", "x")
	ctx, stop := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stop()
	if err := a.Mend(ctx, time.Hour); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
