//go:build darwin || freebsd || openbsd || netbsd || dragonfly

package fsd

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	kqueueEventBufSize = 128
	kqueueWakeByte     = byte(0)
	kqueueNodeMask     = unix.NOTE_WRITE | unix.NOTE_EXTEND | unix.NOTE_DELETE | unix.NOTE_RENAME | unix.NOTE_REVOKE
	errKqueueCreate    = "create kqueue: %w"
	errKqueuePipe      = "create kqueue wake pipe: %w"
	errKqueueOpen      = "open %q for watching: %w"
	errKqueueRegister  = "register vnode watch %q: %w"
	errKqueueKevent    = "wait for kqueue events: %w"
	errKqueueReadDir   = "read watched directory %q: %w"
)

type kqueueNode struct {
	fd    int
	path  string
	isDir bool
}

type kqueueBackend struct {
	kq       int
	wakeR    int
	wakeW    int
	out      chan rawEvent
	errs     chan error
	done     chan struct{}
	closeOne sync.Once
	wg       sync.WaitGroup

	mu         sync.Mutex
	nodes      map[int]*kqueueNode
	byPath     map[string]*kqueueNode
	dirEntries map[string]map[string]bool
	roots      map[string]pruneFunc
	closed     bool
	evBuf      []rawEvent
	errBuf     []error
}

func newBackend() (backend, error) {
	kq, err := unix.Kqueue()
	if err != nil {
		return nil, fmt.Errorf(errKqueueCreate, err)
	}
	pipe := make([]int, 2)
	if err := unix.Pipe(pipe); err != nil {
		_ = unix.Close(kq)
		return nil, fmt.Errorf(errKqueuePipe, err)
	}
	unix.CloseOnExec(pipe[0])
	unix.CloseOnExec(pipe[1])
	_ = unix.SetNonblock(pipe[0], true)
	_ = unix.SetNonblock(pipe[1], true)
	wakeChange := [1]unix.Kevent_t{{
		Ident:  uint64(pipe[0]),
		Filter: unix.EVFILT_READ,
		Flags:  unix.EV_ADD | unix.EV_ENABLE | unix.EV_CLEAR,
	}}
	if _, err := unix.Kevent(kq, wakeChange[:], nil, nil); err != nil {
		_ = unix.Close(pipe[0])
		_ = unix.Close(pipe[1])
		_ = unix.Close(kq)
		return nil, fmt.Errorf(errKqueueRegister, "wake pipe", err)
	}
	b := &kqueueBackend{
		kq:         kq,
		wakeR:      pipe[0],
		wakeW:      pipe[1],
		out:        make(chan rawEvent, backendEventBuffer),
		errs:       make(chan error, defaultErrorBuffer),
		done:       make(chan struct{}),
		nodes:      make(map[int]*kqueueNode),
		byPath:     make(map[string]*kqueueNode),
		dirEntries: make(map[string]map[string]bool),
		roots:      make(map[string]pruneFunc),
	}
	b.wg.Add(1)
	go b.loop()
	return b, nil
}

func (b *kqueueBackend) events() <-chan rawEvent { return b.out }

func (b *kqueueBackend) errors() <-chan error { return b.errs }

func (b *kqueueBackend) close() error {
	b.closeOne.Do(func() {
		close(b.done)
		_, _ = unix.Write(b.wakeW, []byte{kqueueWakeByte})
		b.wg.Wait()
		b.mu.Lock()
		for _, node := range b.nodes {
			_ = unix.Close(node.fd)
		}
		b.nodes = nil
		b.byPath = nil
		b.dirEntries = nil
		b.closed = true
		b.mu.Unlock()
		_ = unix.Close(b.wakeR)
		_ = unix.Close(b.wakeW)
		_ = unix.Close(b.kq)
	})
	return nil
}

func (b *kqueueBackend) reportError(err error) {
	select {
	case b.errs <- err:
	case <-b.done:
	}
}

func (b *kqueueBackend) emitAll(events []rawEvent) bool {
	for _, ev := range events {
		select {
		case b.out <- ev:
		case <-b.done:
			return false
		}
	}
	return true
}

func (b *kqueueBackend) loop() {
	defer b.wg.Done()
	defer close(b.out)
	defer close(b.errs)
	events := make([]unix.Kevent_t, kqueueEventBufSize)
	for {
		n, err := unix.Kevent(b.kq, nil, events, nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			b.reportError(fmt.Errorf(errKqueueKevent, err))
			return
		}
		if n == 0 {
			continue
		}
		outEvents := b.evBuf[:0]
		errs := b.errBuf[:0]
		stop := false
		b.mu.Lock()
		for i := range n {
			ev := events[i]
			fd := int(ev.Ident)
			if fd == b.wakeR {
				stop = true
				break
			}
			if ev.Flags&unix.EV_ERROR != 0 {
				errs = append(errs, fmt.Errorf("kqueue event error on fd %d: %d", fd, ev.Data))
				continue
			}
			node := b.nodes[fd]
			if node == nil {
				continue
			}
			if node.isDir {
				b.handleDirEventLocked(node, ev, &outEvents, &errs)
			} else {
				b.handleFileEventLocked(node, ev, &outEvents, &errs)
			}
		}
		b.mu.Unlock()
		b.evBuf = outEvents
		b.errBuf = errs
		for _, err := range errs {
			b.reportError(err)
		}
		if stop {
			return
		}
		ok := b.emitAll(outEvents)
		clear(outEvents)
		clear(errs)
		b.evBuf = outEvents[:0]
		b.errBuf = errs[:0]
		if !ok {
			return
		}
	}
}

func (b *kqueueBackend) addNodeLocked(path string, isDir bool) error {
	if _, exists := b.byPath[path]; exists {
		return nil
	}
	fd, err := unix.Open(path, kqueueOpenFlags, 0)
	if err != nil {
		return fmt.Errorf(errKqueueOpen, path, err)
	}
	change := [1]unix.Kevent_t{{
		Ident:  uint64(fd),
		Filter: unix.EVFILT_VNODE,
		Flags:  unix.EV_ADD | unix.EV_ENABLE | unix.EV_CLEAR,
		Fflags: uint32(kqueueNodeMask),
	}}
	if _, err := unix.Kevent(b.kq, change[:], nil, nil); err != nil {
		_ = unix.Close(fd)
		return fmt.Errorf(errKqueueRegister, path, err)
	}
	node := &kqueueNode{fd: fd, path: path, isDir: isDir}
	b.nodes[fd] = node
	b.byPath[path] = node
	return nil
}

func (b *kqueueBackend) removeNodeLocked(path string) {
	node, ok := b.byPath[path]
	if !ok {
		return
	}
	_ = unix.Close(node.fd)
	delete(b.nodes, node.fd)
	delete(b.byPath, path)
	if node.isDir {
		delete(b.dirEntries, path)
	}
}

func (b *kqueueBackend) removeTreeLocked(root string) {
	var paths []string
	for path := range b.byPath {
		if isPathUnder(root, path) {
			paths = append(paths, path)
		}
	}
	for _, path := range paths {
		b.removeNodeLocked(path)
	}
}

func (b *kqueueBackend) watch(root string, prune pruneFunc) error {
	b.mu.Lock()
	_, existed := b.roots[root]
	b.roots[root] = prune
	if existed {
		var errs []error
		err := b.scanAndWatchLocked(root, prune, false, nil, &errs)
		b.mu.Unlock()
		for _, reportErr := range errs {
			b.reportError(reportErr)
		}
		return err
	}
	var errs []error
	var events []rawEvent
	err := b.scanAndWatchLocked(root, prune, false, &events, &errs)
	if err != nil {
		b.removeTreeLocked(root)
		delete(b.roots, root)
	}
	b.mu.Unlock()
	for _, reportErr := range errs {
		b.reportError(reportErr)
	}
	if err != nil {
		return err
	}
	b.emitAll(events)
	return nil
}

func (b *kqueueBackend) refresh(root string, prune pruneFunc) error {
	b.mu.Lock()
	b.roots[root] = prune
	var errs []error
	err := b.scanAndWatchLocked(root, prune, false, nil, &errs)
	b.mu.Unlock()
	for _, reportErr := range errs {
		b.reportError(reportErr)
	}
	return err
}

func (b *kqueueBackend) unwatch(root string) error {
	b.mu.Lock()
	delete(b.roots, root)
	b.removeTreeLocked(root)
	b.mu.Unlock()
	return nil
}

func (b *kqueueBackend) findPruneLocked(target string) pruneFunc {
	best := ""
	var bestPrune pruneFunc
	for root, prune := range b.roots {
		if isPathUnder(root, target) {
			if len(root) >= len(best) {
				best = root
				bestPrune = prune
			}
		}
	}
	return bestPrune
}

func (b *kqueueBackend) scanAndWatchLocked(dir string, prune pruneFunc, emit bool, events *[]rawEvent, errs *[]error) error {
	if prune != nil && prune(dir) {
		return nil
	}
	if err := b.addNodeLocked(dir, true); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf(errKqueueReadDir, dir, err)
	}
	names := make(map[string]bool, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(dir, name)
		isDir := entry.IsDir()
		names[name] = isDir
		if isDir {
			if emit && events != nil {
				*events = append(*events, rawEvent{path: path, kind: Create, isDir: true})
			}
			if prune != nil && prune(path) {
				continue
			}
			if err := b.scanAndWatchLocked(path, prune, emit, events, errs); err != nil {
				if errs != nil {
					*errs = append(*errs, err)
				}
			}
			continue
		}
		if entry.Type().IsRegular() {
			if err := b.addNodeLocked(path, false); err != nil {
				if errs != nil {
					*errs = append(*errs, err)
				}
			}
		}
		if emit && events != nil {
			*events = append(*events, rawEvent{path: path, kind: Create, isDir: false})
		}
	}
	b.dirEntries[dir] = names
	return nil
}

func (b *kqueueBackend) handleDirEventLocked(node *kqueueNode, ev unix.Kevent_t, events *[]rawEvent, errs *[]error) {
	if ev.Fflags&(unix.NOTE_DELETE|unix.NOTE_RENAME|unix.NOTE_REVOKE) != 0 {
		b.handleDirGoneLocked(node, events, errs)
		return
	}
	if ev.Fflags&(unix.NOTE_WRITE|unix.NOTE_EXTEND) != 0 {
		b.scanDirLocked(node.path, events, errs)
	}
}

func (b *kqueueBackend) handleDirGoneLocked(node *kqueueNode, events *[]rawEvent, errs *[]error) {
	path := node.path
	info, err := os.Stat(path)
	if err != nil || !info.IsDir() {
		b.removeTreeLocked(path)
		return
	}
	prune := b.findPruneLocked(path)
	b.removeTreeLocked(path)
	*events = append(*events, rawEvent{path: path, kind: Delete, isDir: true})
	*events = append(*events, rawEvent{path: path, kind: Create, isDir: true})
	if err := b.scanAndWatchLocked(path, prune, true, events, errs); err != nil && errs != nil {
		*errs = append(*errs, err)
	}
}

func (b *kqueueBackend) scanDirLocked(dir string, events *[]rawEvent, errs *[]error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			b.removeTreeLocked(dir)
			return
		}
		if errs != nil {
			*errs = append(*errs, fmt.Errorf(errKqueueReadDir, dir, err))
		}
		return
	}
	oldMap := b.dirEntries[dir]
	newMap := make(map[string]bool, len(entries))
	prune := b.findPruneLocked(dir)
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(dir, name)
		isDir := entry.IsDir()
		newMap[name] = isDir
		oldIsDir, existed := oldMap[name]
		if existed && oldIsDir != isDir {
			if oldIsDir {
				b.removeTreeLocked(path)
			} else {
				b.removeNodeLocked(path)
			}
			*events = append(*events, rawEvent{path: path, kind: Delete, isDir: oldIsDir})
			existed = false
		}
		if existed {
			continue
		}
		if isDir {
			*events = append(*events, rawEvent{path: path, kind: Create, isDir: true})
			if prune != nil && prune(path) {
				continue
			}
			if err := b.scanAndWatchLocked(path, prune, true, events, errs); err != nil && errs != nil {
				*errs = append(*errs, err)
			}
			continue
		}
		if entry.Type().IsRegular() {
			if err := b.addNodeLocked(path, false); err != nil && errs != nil {
				*errs = append(*errs, err)
			}
		}
		*events = append(*events, rawEvent{path: path, kind: Create, isDir: false})
	}
	for name, wasDir := range oldMap {
		if _, still := newMap[name]; still {
			continue
		}
		path := filepath.Join(dir, name)
		*events = append(*events, rawEvent{path: path, kind: Delete, isDir: wasDir})
		if wasDir {
			b.removeTreeLocked(path)
		} else {
			b.removeNodeLocked(path)
		}
	}
	b.dirEntries[dir] = newMap
}

func (b *kqueueBackend) handleFileEventLocked(node *kqueueNode, ev unix.Kevent_t, events *[]rawEvent, errs *[]error) {
	path := node.path
	if ev.Fflags&(unix.NOTE_DELETE|unix.NOTE_RENAME|unix.NOTE_REVOKE) != 0 {
		b.removeNodeLocked(path)
		info, err := os.Stat(path)
		if err == nil && !info.IsDir() {
			if err := b.addNodeLocked(path, false); err != nil && errs != nil {
				*errs = append(*errs, err)
			}
			*events = append(*events, rawEvent{path: path, kind: Modify})
			return
		}
		parent := filepath.Dir(path)
		if names, ok := b.dirEntries[parent]; ok {
			delete(names, filepath.Base(path))
		}
		*events = append(*events, rawEvent{path: path, kind: Delete, isDir: false})
		return
	}
	if ev.Fflags&(unix.NOTE_WRITE|unix.NOTE_EXTEND) != 0 {
		*events = append(*events, rawEvent{path: path, kind: Modify})
	}
}
