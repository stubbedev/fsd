package fsd

import (
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode/utf8"
)

const foldKeyStackSize = 256

type specIndex struct {
	mu     sync.RWMutex
	byRoot map[string][]*watchSpec
	toward map[string]int
}

type watchRoot struct {
	path     string
	subtree  bool
	resolved resolvedRoot
}

func newSpecIndex() *specIndex {
	return &specIndex{
		byRoot: make(map[string][]*watchSpec),
		toward: make(map[string]int),
	}
}

func (idx *specIndex) add(specs []*watchSpec) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, spec := range specs {
		key := foldKey(spec.rootSlash)
		idx.byRoot[key] = append(idx.byRoot[key], spec)
		for dir, ok := parentSlash(spec.rootSlash); ok; dir, ok = parentSlash(dir) {
			idx.toward[foldKey(dir)]++
		}
	}
}

func (idx *specIndex) remove(specs []*watchSpec) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, spec := range specs {
		key := foldKey(spec.rootSlash)
		kept := idx.byRoot[key]
		for i, s := range kept {
			if s == spec {
				kept = append(kept[:i], kept[i+1:]...)
				break
			}
		}
		if len(kept) == 0 {
			delete(idx.byRoot, key)
		} else {
			idx.byRoot[key] = kept
		}
		for dir, ok := parentSlash(spec.rootSlash); ok; dir, ok = parentSlash(dir) {
			key := foldKey(dir)
			if idx.toward[key] <= 1 {
				delete(idx.toward, key)
			} else {
				idx.toward[key]--
			}
		}
	}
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
		return idx.toward[dirSlash] > 0
	}
	var buf [foldKeyStackSize]byte
	return idx.toward[string(appendFold(buf[:0], dirSlash))] > 0
}

func (idx *specIndex) match(pathSlash string) bool {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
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
	idx.mu.RLock()
	defer idx.mu.RUnlock()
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

func (idx *specIndex) modifiesChildren(dirSlash string) bool {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	for dir, ok := dirSlash, true; ok; dir, ok = parentSlash(dir) {
		specs := idx.specsAt(dir)
		if len(specs) == 0 {
			continue
		}
		rel := relBelow(dir, dirSlash)
		for _, spec := range specs {
			if rel == "" && spec.literalFile == "" || rel != "" && spec.matcher.canMatchDescendant(rel) {
				return true
			}
		}
	}
	return false
}

func (idx *specIndex) eachLiteralFile(dirSlash string, fn func(name string)) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	for _, spec := range idx.specsAt(dirSlash) {
		if spec.literalFile != "" {
			fn(spec.literalFile)
		}
	}
}

func (idx *specIndex) literalFileAt(pathSlash string) bool {
	dir, ok := parentSlash(pathSlash)
	if !ok {
		return false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	name := relBelow(dir, pathSlash)
	for _, spec := range idx.specsAt(dir) {
		if spec.literalFile != "" && spec.matcher.match(name) {
			return true
		}
	}
	return false
}

type rootPlan struct {
	nest   bool
	roots  map[string]*watchRoot
	nested map[string]int
}

type planChange struct {
	watch   map[string]*watchRoot
	extend  map[string][]watchRegion
	dropped map[string]watchRoot
	before  map[string]watchRoot
	checked map[redirectCheck]bool
}

type redirectCheck struct {
	root   string
	parent string
}

func newRootPlan(nest bool) *rootPlan {
	return &rootPlan{nest: nest, roots: make(map[string]*watchRoot), nested: make(map[string]int)}
}

func (p *rootPlan) without(keys map[string]struct{}) *rootPlan {
	next := &rootPlan{nest: p.nest, roots: make(map[string]*watchRoot, len(p.roots)), nested: maps.Clone(p.nested)}
	for key, r := range p.roots {
		root := *r
		next.roots[key] = &root
	}
	for key := range keys {
		next.unset(key)
	}
	return next
}

func (p *rootPlan) set(key string, r *watchRoot) {
	if _, exists := p.roots[key]; !exists {
		p.countNested(key, 1)
	}
	p.roots[key] = r
}

func (p *rootPlan) unset(key string) {
	if _, exists := p.roots[key]; exists {
		p.countNested(key, -1)
		delete(p.roots, key)
	}
}

func (p *rootPlan) countNested(key string, delta int) {
	for dir := filepath.Dir(key); dir != key; key, dir = dir, filepath.Dir(dir) {
		if p.nested[dir] += delta; p.nested[dir] == 0 {
			delete(p.nested, dir)
		}
	}
}

func (p *rootPlan) add(specs []*watchSpec) *planChange {
	change := &planChange{
		watch:   make(map[string]*watchRoot),
		extend:  make(map[string][]watchRegion),
		dropped: make(map[string]watchRoot),
		before:  make(map[string]watchRoot),
		checked: make(map[redirectCheck]bool),
	}
	for _, spec := range specs {
		region := spec.existing.path
		subtree := spec.needsSubtree()
		owner, ownerKey := p.owner(region)
		if owner == nil || change.redirectedBelow(owner, spec.existing) {
			key := foldKey(region)
			r := &watchRoot{path: region, subtree: subtree}
			p.set(key, r)
			change.watch[key] = r
			if subtree || !p.nest {
				p.absorb(r, key, change)
			}
			continue
		}
		atRoot := samePath(owner.path, region)
		if owner.subtree || (atRoot && !subtree) {
			if _, rewatched := change.watch[ownerKey]; !rewatched {
				change.extend[ownerKey] = append(change.extend[ownerKey], spec.region())
			}
			continue
		}
		change.remember(ownerKey, owner)
		owner.subtree = true
		change.watch[ownerKey] = owner
		delete(change.extend, ownerKey)
		p.absorb(owner, ownerKey, change)
	}
	return change
}

func (p *rootPlan) ownedBy(keys map[string]struct{}, specs []*watchSpec) []*watchSpec {
	var owned []*watchSpec
	for _, spec := range specs {
		_, key := p.owner(spec.existing.path)
		if _, ok := keys[key]; ok {
			owned = append(owned, spec)
		}
	}
	return owned
}

func (p *rootPlan) owner(region string) (*watchRoot, string) {
	for dir := region; ; {
		key := foldKey(dir)
		if r, ok := p.roots[key]; ok && (!p.nest || r.subtree || samePath(r.path, region)) {
			return r, key
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return nil, ""
		}
		dir = parent
	}
}

func (p *rootPlan) absorb(r *watchRoot, key string, change *planChange) {
	if p.nested[key] == 0 {
		return
	}
	for other, nested := range p.roots {
		if other == key || !isPathUnder(r.path, nested.path) || r.redirects(nested.path) {
			continue
		}
		r.subtree = true
		p.unset(other)
		delete(change.extend, other)
		_, existed := change.before[other]
		if _, created := change.watch[other]; created && !existed {
			delete(change.watch, other)
			continue
		}
		delete(change.watch, other)
		change.remember(other, nested)
		change.dropped[other] = change.before[other]
	}
}

func (c *planChange) remember(key string, r *watchRoot) {
	if _, ok := c.before[key]; !ok {
		c.before[key] = *r
	}
}

func (p *rootPlan) revert(change *planChange) {
	for key := range change.watch {
		if _, existed := change.before[key]; !existed {
			p.unset(key)
		}
	}
	for key, before := range change.before {
		r := before
		p.set(key, &r)
	}
}

type existingDir struct {
	path   string
	direct bool
}

func (r *watchRoot) redirects(path string) bool {
	return r.resolved.redirects(r.path, path)
}

func (c *planChange) redirectedBelow(root *watchRoot, d existingDir) bool {
	if samePath(d.path, root.path) {
		return false
	}
	if !d.direct {
		return true
	}
	check := redirectCheck{root: root.path, parent: filepath.Dir(d.path)}
	redirected, ok := c.checked[check]
	if !ok {
		redirected = root.redirects(check.parent)
		c.checked[check] = redirected
	}
	return redirected
}

func redirectedBetween(root, path string) bool {
	for dir := path; !samePath(dir, root); {
		if info, err := os.Lstat(dir); err == nil && redirects(dir, info) {
			return true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return false
		}
		dir = parent
	}
	return false
}

func redirects(path string, info fs.FileInfo) bool {
	return info.Mode()&(fs.ModeSymlink|fs.ModeIrregular) != 0 || isShortName(path)
}

func statDirect(path string) (info fs.FileInfo, direct bool, err error) {
	info, err = os.Lstat(path)
	if err != nil {
		return nil, false, err
	}
	direct = !redirects(path, info)
	if !info.Mode().IsRegular() && !info.IsDir() {
		info, err = os.Stat(path)
	}
	return info, direct, err
}

func existingDirRoot(path string) existingDir {
	cur := filepath.Clean(path)
	for {
		info, direct, err := statDirect(cur)
		if err == nil && info.IsDir() {
			return existingDir{path: cur, direct: direct}
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return existingDir{path: cur, direct: true}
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

func foldKey(s string) string {
	if !isWindows {
		return s
	}
	return string(appendFold(nil, s))
}

func appendFold(dst []byte, s string) []byte {
	for _, r := range s {
		dst = utf8.AppendRune(dst, foldRune(r))
	}
	return dst
}
