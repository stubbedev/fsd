package fsd

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"
)

const foldKeyStackSize = 256

type specIndex struct {
	groups []*specGroup
	byRoot map[string][]*watchSpec
	toward map[string]struct{}
}

type watchRoot struct {
	path    string
	subtree bool
}

func newSpecIndex(groups []*specGroup) *specIndex {
	idx := &specIndex{
		groups: groups,
		byRoot: make(map[string][]*watchSpec),
		toward: make(map[string]struct{}),
	}
	for _, g := range groups {
		for _, spec := range g.specs {
			key := string(appendFold(nil, spec.rootSlash))
			idx.byRoot[key] = append(idx.byRoot[key], spec)
			for dir, ok := parentSlash(spec.rootSlash); ok; dir, ok = parentSlash(dir) {
				key := string(appendFold(nil, dir))
				if _, seen := idx.toward[key]; seen {
					break
				}
				idx.toward[key] = struct{}{}
			}
		}
	}
	return idx
}

func (idx *specIndex) specsAt(dirSlash string) []*watchSpec {
	if !isWindows {
		return idx.byRoot[dirSlash]
	}
	var buf [foldKeyStackSize]byte
	return idx.byRoot[string(appendFold(buf[:0], dirSlash))]
}

func (idx *specIndex) leadsToSpec(dirSlash string) bool {
	if !isWindows {
		_, ok := idx.toward[dirSlash]
		return ok
	}
	var buf [foldKeyStackSize]byte
	_, ok := idx.toward[string(appendFold(buf[:0], dirSlash))]
	return ok
}

func (idx *specIndex) match(pathSlash string) bool {
	for dir, ok := parentSlash(pathSlash); ok; dir, ok = parentSlash(dir) {
		specs := idx.specsAt(dir)
		if len(specs) == 0 {
			continue
		}
		rel := relBelow(dir, pathSlash)
		for _, spec := range specs {
			if spec.matcher.match(rel) {
				return true
			}
		}
	}
	return false
}

func (idx *specIndex) needsDir(dirSlash string) bool {
	if idx.leadsToSpec(dirSlash) {
		return true
	}
	for dir, ok := dirSlash, true; ok; dir, ok = parentSlash(dir) {
		specs := idx.specsAt(dir)
		if len(specs) == 0 {
			continue
		}
		rel := relBelow(dir, dirSlash)
		for _, spec := range specs {
			if rel == "" || spec.matcher.canMatchDescendant(rel) {
				return true
			}
		}
	}
	return false
}

func (idx *specIndex) plan(nest bool) []watchRoot {
	byPath := make(map[string]*watchRoot)
	var order []*watchRoot
	for _, g := range idx.groups {
		for _, spec := range g.specs {
			existing := existingDirRoot(spec.root)
			subtree := spec.deep || !samePath(existing, filepath.Clean(spec.root))
			key := string(appendFold(nil, existing))
			if r, ok := byPath[key]; ok {
				r.subtree = r.subtree || subtree
				continue
			}
			r := &watchRoot{path: existing, subtree: subtree}
			byPath[key] = r
			order = append(order, r)
		}
	}
	slices.SortFunc(order, func(a, b *watchRoot) int { return len(a.path) - len(b.path) })
	kept := make(map[string]*watchRoot, len(order))
	roots := make([]watchRoot, 0, len(order))
	for _, r := range order {
		if ancestor := keptAncestor(kept, r.path, nest); ancestor != nil {
			ancestor.subtree = true
			continue
		}
		kept[string(appendFold(nil, r.path))] = r
	}
	for _, r := range order {
		if kept[string(appendFold(nil, r.path))] == r {
			roots = append(roots, *r)
		}
	}
	slices.SortFunc(roots, func(a, b watchRoot) int { return strings.Compare(a.path, b.path) })
	return roots
}

func keptAncestor(kept map[string]*watchRoot, path string, nest bool) *watchRoot {
	for dir := filepath.Dir(path); ; dir = filepath.Dir(dir) {
		if r, ok := kept[string(appendFold(nil, dir))]; ok && (!nest || r.subtree) {
			return r
		}
		if filepath.Dir(dir) == dir {
			return nil
		}
	}
}

func existingDirRoot(path string) string {
	cur := filepath.Clean(path)
	for {
		info, err := os.Stat(cur)
		if err == nil && info.IsDir() {
			return cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur
		}
		cur = parent
	}
}

func parentSlash(p string) (string, bool) {
	i := strings.LastIndexByte(p, slashSep[0])
	if i < 0 || i == len(p)-1 {
		return "", false
	}
	parent := p[:i]
	if parent == "" || parent[len(parent)-1] == driveColon {
		parent = p[:i+1]
	}
	return parent, true
}

func relBelow(dir, path string) string {
	rel := path[len(dir):]
	if rel != "" && rel[0] == slashSep[0] {
		return rel[1:]
	}
	return rel
}

func appendFold(dst []byte, s string) []byte {
	if !isWindows {
		return append(dst, s...)
	}
	for _, r := range s {
		dst = utf8.AppendRune(dst, foldRune(r))
	}
	return dst
}
