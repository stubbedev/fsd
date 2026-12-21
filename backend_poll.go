//go:build !linux && !windows && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package fsd

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const (
	pollInterval   = time.Second
	pollWalkErrMSG = "scan %q: %w"
)

type pollRootScan struct {
	root  string
	prune pruneFunc
}

type pollEntry struct {
	isDir bool
	size  int64
	mod   time.Time
}

type pollBackend struct {
	out      chan rawEvent
	errs     chan error
	done     chan struct{}
	closeOne sync.Once
	wg       sync.WaitGroup
	wake     chan struct{}

	mu       sync.Mutex
	roots    map[string]pruneFunc
	snap     map[string]pollEntry
	nextSnap map[string]pollEntry
	rootBuf  []pollRootScan
	closed   bool
}

func newBackend() (backend, error) {
	b := &pollBackend{
		out:      make(chan rawEvent, backendEventBuffer),
		errs:     make(chan error, defaultErrorBuffer),
		done:     make(chan struct{}),
		wake:     make(chan struct{}, 1),
		roots:    make(map[string]pruneFunc),
		snap:     make(map[string]pollEntry),
		nextSnap: make(map[string]pollEntry),
	}
	b.wg.Add(1)
	go b.loop()
	return b, nil
}

func (b *pollBackend) events() <-chan rawEvent { return b.out }

func (b *pollBackend) errors() <-chan error { return b.errs }

func (b *pollBackend) close() error {
	b.closeOne.Do(func() {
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

func (b *pollBackend) notify() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *pollBackend) watch(root string, prune pruneFunc) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	b.roots[root] = prune
	b.mu.Unlock()
	entries, err := b.scanRoot(root, prune)
	if err != nil {
		b.mu.Lock()
		delete(b.roots, root)
		b.mu.Unlock()
		return err
	}
	b.mu.Lock()
	for path, entry := range entries {
		b.snap[path] = entry
	}
	b.mu.Unlock()
	return nil
}

func (b *pollBackend) refresh(root string, prune pruneFunc) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	b.roots[root] = prune
	b.mu.Unlock()
	entries, err := b.scanRoot(root, prune)
	if err != nil {
		return err
	}
	b.mu.Lock()
	for path, entry := range entries {
		b.snap[path] = entry
	}
	b.mu.Unlock()
	return nil
}

func (b *pollBackend) unwatch(root string) error {
	b.mu.Lock()
	delete(b.roots, root)
	for path := range b.snap {
		if isPathUnder(root, path) {
			delete(b.snap, path)
		}
	}
	b.mu.Unlock()
	return nil
}

func (b *pollBackend) scanRoot(root string, prune pruneFunc) (map[string]pollEntry, error) {
	entries := make(map[string]pollEntry)
	if err := b.scanRootInto(root, prune, entries); err != nil {
		return nil, err
	}
	return entries, nil
}

func (b *pollBackend) scanRootInto(root string, prune pruneFunc, entries map[string]pollEntry) error {
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if path == root {
				return err
			}
			if d != nil && d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if path == root {
			return nil
		}
		if d.IsDir() && prune != nil && prune(path) {
			return filepath.SkipDir
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return nil
		}
		entries[path] = pollEntry{isDir: d.IsDir(), size: info.Size(), mod: info.ModTime()}
		return nil
	})
	if err != nil {
		return fmt.Errorf(pollWalkErrMSG, root, err)
	}
	return nil
}

func (b *pollBackend) loop() {
	defer b.wg.Done()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-b.wake:
		case <-ticker.C:
			b.pollOnce()
		case <-b.done:
			return
		}
	}
}

func (b *pollBackend) pollOnce() {
	b.mu.Lock()
	next := b.nextSnap
	clear(next)
	roots := b.rootBuf[:0]
	for root, prune := range b.roots {
		roots = append(roots, pollRootScan{root: root, prune: prune})
	}
	sort.Slice(roots, func(i, j int) bool { return roots[i].root < roots[j].root })
	var errs []error
	for _, rs := range roots {
		if err := b.scanRootInto(rs.root, rs.prune, next); err != nil {
			errs = append(errs, err)
		}
	}
	old := b.snap
	var events []rawEvent
	for path, entry := range next {
		prev, existed := old[path]
		switch {
		case !existed:
			events = append(events, rawEvent{path: path, kind: Create, isDir: entry.isDir})
		case prev.isDir != entry.isDir:
			events = append(events, rawEvent{path: path, kind: Delete, isDir: prev.isDir})
			events = append(events, rawEvent{path: path, kind: Create, isDir: entry.isDir})
		case !entry.isDir && (prev.size != entry.size || !prev.mod.Equal(entry.mod)):
			events = append(events, rawEvent{path: path, kind: Modify, isDir: false})
		}
	}
	for path, prev := range old {
		if _, exists := next[path]; !exists {
			if isPathUnderAnyRoot(path, roots) {
				events = append(events, rawEvent{path: path, kind: Delete, isDir: prev.isDir})
			}
		}
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].path == events[j].path {
			return events[i].kind < events[j].kind
		}
		return events[i].path < events[j].path
	})
	if !b.closed {
		b.snap = next
		b.nextSnap = old
		clear(b.nextSnap)
	}
	b.rootBuf = roots[:0]
	b.mu.Unlock()
	for _, err := range errs {
		b.reportError(err)
	}
	for _, ev := range events {
		select {
		case b.out <- ev:
		case <-b.done:
			return
		}
	}
}

func isPathUnderAnyRoot(path string, roots []pollRootScan) bool {
	for _, rs := range roots {
		if isPathUnder(rs.root, path) {
			return true
		}
	}
	return false
}

func (b *pollBackend) reportError(err error) {
	select {
	case b.errs <- err:
	case <-b.done:
	}
}
