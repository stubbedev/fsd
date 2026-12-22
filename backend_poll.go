//go:build fsd_poll || !(linux || windows || darwin || freebsd || openbsd || netbsd || dragonfly)

package fsd

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"slices"
	"sync"
	"time"
)

const exactFlush = true

const nestRoots = true

const (
	pollInterval   = time.Second
	errPollScanMsg = "scan %q: %w"
)

type pollEntry struct {
	isDir bool
	size  int64
	mod   time.Time
}

type pollSnapshot map[string]pollEntry

type pollRoot struct {
	path    string
	prune   pruneFunc
	subtree bool
}

type pollBackend struct {
	sink
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu     sync.Mutex
	roots  rootSet
	known  pollSnapshot
	closed bool

	scanMu   sync.Mutex
	snap     pollSnapshot
	next     pollSnapshot
	knownBuf pollSnapshot
	rootBuf  []pollRoot
	failing  map[string]struct{}
	loopBuf  batch
}

func newBackend(hints kernelHints) (backend, error) {
	b := &pollBackend{
		sink:     newSink(),
		roots:    make(rootSet),
		known:    make(pollSnapshot),
		snap:     make(pollSnapshot),
		next:     make(pollSnapshot),
		knownBuf: make(pollSnapshot),
		failing:  make(map[string]struct{}),
		loopBuf:  batch{accepts: hints.accepts},
	}
	if !hints.flushOnly() {
		b.wg.Go(b.loop)
	}
	return b, nil
}

func (b *pollBackend) close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		b.mu.Unlock()
		close(b.done)
		b.wg.Wait()
		close(b.out)
		close(b.errs)
	})
	return nil
}

func (b *pollBackend) watch(roots []watchRoot, prune pruneFunc) error {
	return watchEach(roots, func(root watchRoot) error { return b.watchRoot(root, prune) })
}

func (b *pollBackend) watchRoot(root watchRoot, prune pruneFunc) error {
	kind := regionDir
	if root.subtree {
		kind = regionTree
	}
	return b.seed(root, prune, []watchRegion{{path: root.path, kind: kind}})
}

func (b *pollBackend) extend(root watchRoot, prune pruneFunc, regions []watchRegion) error {
	return b.seed(root, prune, regions)
}

func (b *pollBackend) seed(root watchRoot, prune pruneFunc, regions []watchRegion) error {
	seen := make(pollSnapshot)
	for _, region := range regions {
		if region.kind == regionFile {
			if err := statInto(seen, region.path); err != nil {
				return err
			}
			continue
		}
		if region.kind == regionTree {
			info, err := os.Lstat(region.path)
			if errors.Is(err, fs.ErrNotExist) || err == nil && !info.IsDir() {
				continue
			}
			if err != nil {
				return fmt.Errorf(errPollScanMsg, region.path, err)
			}
		}
		scan := pollRoot{path: region.path, prune: prune, subtree: region.kind == regionTree}
		var rootErr error
		scanInto(seen, scan, func(dir string, err error) {
			if dir == scan.path {
				rootErr = err
			}
		})
		if rootErr != nil {
			return rootErr
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	b.roots[root.path] = rootEntry{prune: prune, subtree: root.subtree}
	maps.Copy(b.known, seen)
	return nil
}

func (b *pollBackend) unwatch(roots []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, root := range roots {
		delete(b.roots, root)
	}
}

func statInto(snap pollSnapshot, path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf(errPollScanMsg, path, err)
	}
	snap[path] = pollEntry{isDir: info.IsDir(), size: info.Size(), mod: info.ModTime()}
	return nil
}

func scanInto(snap pollSnapshot, root pollRoot, visited func(dir string, err error)) {
	entries, err := readUnsorted(root.path)
	if err != nil {
		err = fmt.Errorf(errPollScanMsg, root.path, err)
	}
	visited(root.path, err)
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			continue
		}
		path := joinPath(root.path, entry.Name())
		snap[path] = pollEntry{isDir: entry.IsDir(), size: info.Size(), mod: info.ModTime()}
		if entry.IsDir() && root.subtree && !root.prune(path) {
			scanInto(snap, pollRoot{path: path, prune: root.prune, subtree: true}, visited)
		}
	}
}

func readUnsorted(dir string) ([]os.DirEntry, error) {
	f, err := os.Open(dir) //nolint:gosec // dir lies under a watched root
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.ReadDir(-1)
}

func (b *pollBackend) loop() {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if !b.scan() {
				return
			}
		case <-b.done:
			return
		}
	}
}

func (b *pollBackend) takeRoots() []pollRoot {
	b.mu.Lock()
	defer b.mu.Unlock()
	roots := b.rootBuf[:0]
	for path, entry := range b.roots {
		roots = append(roots, pollRoot{path: path, prune: entry.prune, subtree: entry.subtree})
	}
	b.known, b.knownBuf = b.knownBuf, b.known
	return roots
}

func (b *pollBackend) flush() error {
	select {
	case <-b.done:
		return ErrClosed
	default:
	}
	if !b.scan() {
		return ErrClosed
	}
	return nil
}

func (b *pollBackend) scan() bool {
	b.scanMu.Lock()
	defer b.scanMu.Unlock()
	return b.scanLocked()
}

func (b *pollBackend) scanLocked() bool {
	roots := b.takeRoots()
	b.rootBuf = roots
	bt := &b.loopBuf
	next := b.next
	known := b.knownBuf
	visited := func(dir string, err error) {
		gone := errors.Is(err, fs.ErrNotExist)
		if err == nil || gone && !slices.ContainsFunc(roots, func(r pollRoot) bool { return r.path == dir }) {
			delete(b.failing, dir)
			return
		}
		_, reported := b.failing[dir]
		b.failing[dir] = struct{}{}
		if gone {
			if !reported {
				bt.addRootDeletion(dir, scopeRootGone)
			}
			return
		}
		keepUnder(dir, next, known)
		keepUnder(dir, next, b.snap)
		if !reported {
			bt.fail(err)
		}
	}
	for _, root := range roots {
		scanInto(next, root, visited)
	}
	under := func(path string) bool {
		return slices.ContainsFunc(roots, func(r pollRoot) bool { return isPathUnder(r.path, path) })
	}
	for path, entry := range next {
		prev, existed := b.snap[path]
		if !existed {
			prev, existed = known[path]
		}
		switch {
		case !existed:
			bt.add(path, Create, entry.isDir)
		case prev.isDir != entry.isDir:
			bt.add(path, Delete, prev.isDir)
			bt.add(path, Create, entry.isDir)
		case !entry.isDir && (prev.size != entry.size || !prev.mod.Equal(entry.mod)):
			bt.add(path, Modify, false)
		}
	}
	for path, prev := range b.snap {
		if _, exists := next[path]; !exists && under(path) {
			bt.add(path, Delete, prev.isDir)
		}
	}
	for path, prev := range known {
		_, exists := next[path]
		_, tracked := b.snap[path]
		if !exists && !tracked && under(path) {
			bt.add(path, Delete, prev.isDir)
		}
	}
	clear(known)
	slices.SortStableFunc(bt.events, func(x, y rawEvent) int { return cmp.Compare(x.path, y.path) })
	clear(b.snap)
	b.snap, b.next = next, b.snap
	return b.deliver(bt)
}

func keepUnder(dir string, next, prior pollSnapshot) {
	for path, entry := range prior {
		if path != dir && isPathUnder(dir, path) {
			next[path] = entry
		}
	}
}
