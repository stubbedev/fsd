//go:build fsd_poll || !(linux || windows || darwin || freebsd || openbsd || netbsd || dragonfly)

package fsd

import (
	"cmp"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

const nestRoots = false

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
	path  string
	prune pruneFunc
}

type pollBackend struct {
	sink
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu     sync.Mutex
	roots  rootSet
	seeds  map[string]pollSnapshot
	closed bool

	snap    pollSnapshot
	next    pollSnapshot
	rootBuf []pollRoot
	loopBuf batch
}

func newBackend() (backend, error) {
	b := &pollBackend{
		sink:  newSink(),
		roots: make(rootSet),
		seeds: make(map[string]pollSnapshot),
		snap:  make(pollSnapshot),
		next:  make(pollSnapshot),
	}
	b.wg.Go(b.loop)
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

func (b *pollBackend) watch(root watchRoot, prune pruneFunc) error {
	seed := make(pollSnapshot)
	if err := scanInto(seed, pollRoot{path: root.path, prune: prune}); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	b.roots[root.path] = rootEntry{prune: prune, subtree: root.subtree}
	b.seeds[root.path] = seed
	return nil
}

func (b *pollBackend) extend(root watchRoot, prune pruneFunc, regions []string) error {
	seeds := make(map[string]pollSnapshot, len(regions))
	for _, region := range regions {
		seed := make(pollSnapshot)
		if err := scanInto(seed, pollRoot{path: region, prune: prune}); err != nil {
			return err
		}
		seeds[region] = seed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	b.roots[root.path] = rootEntry{prune: prune, subtree: root.subtree}
	maps.Copy(b.seeds, seeds)
	return nil
}

func (b *pollBackend) unwatch(root string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.roots, root)
	delete(b.seeds, root)
}

func scanInto(snap pollSnapshot, root pollRoot) error {
	err := filepath.WalkDir(root.path, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if path == root.path {
				return err
			}
			if d != nil && d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if path == root.path {
			return nil
		}
		if d.IsDir() && root.prune(path) {
			return filepath.SkipDir
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		snap[path] = pollEntry{isDir: d.IsDir(), size: info.Size(), mod: info.ModTime()}
		return nil
	})
	if err != nil {
		return fmt.Errorf(errPollScanMsg, root.path, err)
	}
	return nil
}

func (b *pollBackend) loop() {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if !b.pollOnce() {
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
		roots = append(roots, pollRoot{path: path, prune: entry.prune})
	}
	for root, seed := range b.seeds {
		for path := range b.snap {
			if isPathUnder(root, path) {
				delete(b.snap, path)
			}
		}
		maps.Copy(b.snap, seed)
	}
	clear(b.seeds)
	return roots
}

func (b *pollBackend) pollOnce() bool {
	roots := b.takeRoots()
	b.rootBuf = roots
	bt := &b.loopBuf
	next := b.next
	for _, root := range roots {
		if err := scanInto(next, root); err != nil {
			bt.fail(err)
		}
	}
	for path, entry := range next {
		prev, existed := b.snap[path]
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
		if _, exists := next[path]; exists {
			continue
		}
		if slices.ContainsFunc(roots, func(r pollRoot) bool { return isPathUnder(r.path, path) }) {
			bt.add(path, Delete, prev.isDir)
		}
	}
	slices.SortStableFunc(bt.events, func(x, y rawEvent) int { return cmp.Compare(x.path, y.path) })
	clear(b.snap)
	b.snap, b.next = next, b.snap
	return b.deliver(bt)
}
