package disk

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestWrite(t *testing.T) {
	p := filepath.Join(t.TempDir(), "new folder", "f")
	if err := Write(p, []byte("1")); err != nil {
		t.Fatal(err)
	}
	was := Sync
	defer func() { Sync = was }()
	bad := errors.New("no")
	Sync = func(*os.File) error { return bad }
	if err := Write(p, []byte("2")); !errors.Is(err, bad) {
		t.Fatal(err)
	}
	if err := WriteSoft(p+"soft", nil); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(p); string(b) != "1" {
		t.Fatalf("not whole: %q", b)
	}
	if es, _ := os.ReadDir(filepath.Dir(p)); len(es) != 2 {
		t.Fatal("something is left: ", es)
	}
	if Write(filepath.Join(p, "in a file", "f"), nil) == nil {
		t.Fatal("written in a file")
	}
}

func TestLock(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lock")
	a, err := Lock(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Lock(p); !errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
	a.Close()
	b, err := Lock(p)
	if err != nil {
		t.Fatal(err)
	}
	b.Close()
	if _, err := Lock(filepath.Join(p, "in")); err == nil || errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
}

// The programs of one user see each other's locks; with no place for them,
// nobody is kept out, and that is said.
func TestLockUser(t *testing.T) {
	home := t.TempDir()
	for _, k := range []string{"HOME", "XDG_CACHE_HOME", "LocalAppData", "TMPDIR"} {
		t.Setenv(k, home)
	}
	a, err := LockUser("x")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LockUser("x"); !errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
	b, err := LockUser("y")
	if err != nil {
		t.Fatal(err)
	}
	a.Close()
	b.Close()
	for _, k := range []string{"HOME", "XDG_CACHE_HOME", "LocalAppData"} {
		t.Setenv(k, "")
	}
	if a, err = LockUser("x"); err != nil {
		t.Fatal(err)
	}
	a.Close()
	if err := os.WriteFile(filepath.Join(home, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", filepath.Join(home, "file"))
	for range 2 {
		if a, err = LockUser("x"); !errors.Is(err, ErrNoLock) || a.Close() != nil {
			t.Fatal(err)
		}
	}
}
