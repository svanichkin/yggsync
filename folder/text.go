package folder

import (
	"bytes"
	"path"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/svanichkin/yggsync"
	"github.com/svanichkin/yggsync/internal/diff"
)

const maxText = 1 << 20

var textExts = strings.Fields(`txt text md markdown org rst tex adoc csv tsv log ini conf cfg toml yaml yml env
	go c h cc cpp hpp m mm swift kt java js ts jsx tsx css scss py rb rs php pl lua sh bash zsh fish sql r jl
	ex exs erl hs ml clj scala dart zig nim vue svelte cmake mk gradle proto graphql diff patch srt vtt`)

// IsText is whether a file is taken for a text by its name: notes and programs,
// not what a merge by lines could break unseen (JSON, XML, HTML, cards).
func IsText(p string) bool {
	name := strings.ToLower(path.Base(p))
	if ext := path.Ext(name); ext != "" && ext != name {
		return slices.Contains(textExts, ext[1:])
	}
	return slices.Contains([]string{"readme", "license", "makefile", "dockerfile", "todo", "notes", ".gitignore"}, name)
}

func (f *Folder) merges(it yggsync.Item) bool {
	return it.Meta != metaDir && it.Size <= maxText && !hidden(it.Key) && f.opts.Text(it.Key)
}

// mergeText puts together what was changed in different places of a text. Two
// changes of one place, or side by side, are not to be guessed at.
func mergeText(_ string, base, earlier, later []byte) ([]byte, error) {
	for _, b := range [][]byte{base, earlier, later} {
		if b == nil || !utf8.Valid(b) || bytes.IndexByte(b, 0) >= 0 {
			return nil, yggsync.ErrUnmerged
		}
	}
	o, a, b := bytes.SplitAfter(base, []byte("\n")), bytes.SplitAfter(earlier, []byte("\n")), bytes.SplitAfter(later, []byte("\n"))
	inA, inB := diff.Lines(o, a), diff.Lines(o, b)
	var out []byte
	i, x, y := 0, 0, 0
	for i < len(o) || x < len(a) || y < len(b) {
		if i < len(o) && inA[i] == x && inB[i] == y {
			out = append(out, o[i]...)
			i, x, y = i+1, x+1, y+1
			continue
		}
		// Up to the next line that is in all three.
		j, u, v := i, len(a), len(b)
		for ; j < len(o); j++ {
			if inA[j] >= 0 && inB[j] >= 0 {
				u, v = inA[j], inB[j]
				break
			}
		}
		was, one, two := bytes.Join(o[i:j], nil), bytes.Join(a[x:u], nil), bytes.Join(b[y:v], nil)
		switch {
		case bytes.Equal(one, was), bytes.Equal(one, two):
			out = append(out, two...)
		case bytes.Equal(two, was):
			out = append(out, one...)
		default:
			return nil, yggsync.ErrUnmerged
		}
		i, x, y = j, u, v
	}
	return out, nil
}
