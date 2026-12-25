package kv

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/svanichkin/yggsync/folder"
	"github.com/svanichkin/yggsync/sourcetest"
)

// A folder there, a store here: what is no value is not fetched.
func TestTooLongFromFolder(t *testing.T) {
	x, y := sourcetest.Node(t, "a"), sourcetest.Node(t, "b")
	must(t, x.Add(y.Address()), y.Add(x.Address()))
	dir := t.TempDir()
	film := make([]byte, 20<<20)
	for i := range film {
		film[i] = byte(i * i >> 7)
	}
	must(t, os.WriteFile(filepath.Join(dir, "film"), film, 0o600), os.WriteFile(filepath.Join(dir, "note"), []byte("1"), 0o600))
	f, err := folder.Share(x, "test", dir, folder.Options{})
	must(t, err)
	defer f.Close()
	s := share(t, y, newApp(), Options{})
	sourcetest.Exchange(t, x, y)
	want(t, s, map[string]string{"note": "1"})
	if es, _ := os.ReadDir(filepath.Join(y.Dir(), "tmp")); len(es) != 0 {
		t.Fatal(es[0].Name(), "was fetched")
	}
}
