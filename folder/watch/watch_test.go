package watch

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/folder"
	"github.com/svanichkin/yggsync/sourcetest"
)

func TestFolder(t *testing.T) {
	quiet, check = 50*time.Millisecond, 100*time.Millisecond
	for _, many := range []bool{false, true} { // too many to be watched: looked through
		if many {
			most = 0
		}
		run(t)
	}
}

func run(t *testing.T) {
	n, dir := sourcetest.Node(t, "a"), t.TempDir()
	f, err := folder.Share(n, "docs", dir, folder.Options{Every: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- Folder(ctx, f) }()
	defer func() { stop(); <-done; f.Close() }()
	write := func(p string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Join(dir, filepath.Dir(p)), 0o777); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, p), []byte(p), 0o666); err != nil {
			t.Fatal(err)
		}
		seen(t, n, p)
	}
	write("one")
	write("new/in/two")
	write("new/in/three")
	time.Sleep(200 * time.Millisecond)

	// The disk away, and back.
	if err := os.Rename(dir, dir+"-aside"); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(20 * time.Second); !f.Waiting(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("it is not known to be away")
		}
	}
	if err := os.Rename(dir+"-aside", dir); err != nil {
		t.Fatal(err)
	}
	write("back")
	write("new/in/back")
}

func seen(t *testing.T, n *yggsync.Node, p string) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, ok := n.Item("docs", p); ok {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%s is not seen", p)
		}
	}
}
