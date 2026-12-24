//go:build !fsd_poll && (freebsd || openbsd || netbsd || dragonfly)

package fsd

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

const exactFlush = true

const backendName = "kqueue"

const nestRoots = false

const (
	kqueueEventBufSize = 128
	kqueueMaxPending   = 256
	kqueueReadDirChunk = 256
	kqueueWakeBufSize  = 64
	kqueueNodeMask     = unix.NOTE_WRITE | unix.NOTE_EXTEND | unix.NOTE_DELETE | unix.NOTE_RENAME | unix.NOTE_REVOKE
	kqueueGoneMask     = unix.NOTE_DELETE | unix.NOTE_RENAME | unix.NOTE_REVOKE
	kqueueWriteMask    = unix.NOTE_WRITE | unix.NOTE_EXTEND
	kqueueAttribMask   = unix.NOTE_ATTRIB | unix.NOTE_LINK
	kqueueAddFlags     = unix.EV_ADD | unix.EV_ENABLE | unix.EV_CLEAR
	kqueueWakeName     = "wake pipe"
	errKqueueCreate    = "create kqueue: %w"
	errKqueuePipe      = "create kqueue wake pipe: %w"
	errKqueueOpen      = "open %q for watching: %w"
	errKqueueRegister  = "register vnode watch %q: %w"
	errKqueueKevent    = "wait for kqueue events: %w"
	errKqueueReadDir   = "read watched directory %q: %w"
)

var kqueueKindBits = kindBits{
	Modify:       kqueueWriteMask,
	Attrib:       kqueueAttribMask,
	Open:         kqueueOpenNote,
	CloseWrite:   kqueueCloseWriteNote,
	CloseNoWrite: kqueueCloseNote,
}

var supportedKinds = kqueueKindBits.reported()

var (
	kqueueWakeMsg = []byte{0}
	kqueueNoWait  unix.Timespec
)

type kqueueEntry struct {
	isDir   bool
	regular bool
	gone    bool
	seen    uint64
}

type kqueueNode struct {
	fd         int
	path       string
	gen        uint64
	submission uint64
	listed     bool
	entries    map[string]kqueueEntry
}

type kqueueCreated struct {
	name    string
	isDir   bool
	regular bool
}

type kqueueWalk struct {
	prune  pruneFunc
	bt     *batch
	onFile func(path string)
	onDir  func(path string)
}

type kqueueBackend struct {
	sink
	kq        int
	wakeR     int
	wakeW     int
	closeOnce sync.Once
	wg        sync.WaitGroup

	hints      kernelHints
	dirNotes   uint32
	fileNotes  uint32
	mu         sync.Mutex
	nodes      map[int]*kqueueNode
	byPath     map[string]*kqueueNode
	roots      rootSet
	gen        uint64
	closed     bool
	changes    []unix.Kevent_t
	submission uint64
	closing    []int
	pulled     bool
	pullMu     sync.Mutex
	pullEvents []unix.Kevent_t
	flushes    []chan struct{}
	wakeBuf    []byte
	receipts   []unix.Kevent_t
	dirQueue   []*kqueueNode
	created    []kqueueCreated
	loopBatch  batch
	adoptFile  func(path string)
	adoptDir   func(path string)
	ignorePath func(path string)
}

func newBackend(hints kernelHints) (backend, error) {
	kq, err := unix.Kqueue()
	if err != nil {
		return nil, fmt.Errorf(errKqueueCreate, err)
	}
	var pipe [pipeEnds]int
	if err := unix.Pipe(pipe[:]); err != nil {
		_ = unix.Close(kq)
		return nil, fmt.Errorf(errKqueuePipe, err)
	}
	for _, fd := range pipe {
		unix.CloseOnExec(fd)
		if err := unix.SetNonblock(fd, true); err != nil {
			_ = unix.Close(pipe[0])
			_ = unix.Close(pipe[1])
			_ = unix.Close(kq)
			return nil, fmt.Errorf(errKqueuePipe, err)
		}
	}
	wake := []unix.Kevent_t{{Ident: uint64(pipe[0]), Filter: unix.EVFILT_READ, Flags: kqueueAddFlags}} //nolint:gosec // file descriptors are non-negative
	if _, err := unix.Kevent(kq, wake, nil, nil); err != nil {
		_ = unix.Close(pipe[0])
		_ = unix.Close(pipe[1])
		_ = unix.Close(kq)
		return nil, fmt.Errorf(errKqueueRegister, kqueueWakeName, err)
	}
	dirNotes := uint32(kqueueNodeMask)
	if hints.kinds().has(Attrib) {
		dirNotes |= unix.NOTE_ATTRIB
	}
	b := &kqueueBackend{
		sink:       newSink(),
		hints:      hints,
		dirNotes:   dirNotes,
		fileNotes:  kqueueGoneMask | kqueueKindBits.mask(hints.kinds()),
		kq:         kq,
		wakeR:      pipe[0],
		wakeW:      pipe[1],
		nodes:      make(map[int]*kqueueNode),
		byPath:     make(map[string]*kqueueNode),
		roots:      make(rootSet),
		changes:    make([]unix.Kevent_t, 0, kqueueMaxPending),
		receipts:   make([]unix.Kevent_t, kqueueMaxPending),
		wakeBuf:    make([]byte, kqueueWakeBufSize),
		ignorePath: func(string) {},
		loopBatch:  batch{accepts: hints.accepts},
	}
	b.adoptFile = func(path string) { b.loopBatch.add(path, Create, false) }
	b.adoptDir = func(path string) { b.loopBatch.add(path, Create, true) }
	if hints.flushOnly() {
		b.pulled = true
		b.pullEvents = make([]unix.Kevent_t, kqueueEventBufSize)
	} else {
		b.wg.Go(b.loop)
	}
	return b, nil
}

func (b *kqueueBackend) close() error {
	b.closeOnce.Do(func() {
		close(b.done)
		_, _ = unix.Write(b.wakeW, kqueueWakeMsg)
		b.wg.Wait()
		b.pullMu.Lock()
		defer b.pullMu.Unlock()
		b.mu.Lock()
		b.closed = true
		for fd := range b.nodes {
			_ = unix.Close(fd)
		}
		b.closePendingLocked()
		clear(b.nodes)
		clear(b.byPath)
		b.mu.Unlock()
		_ = unix.Close(b.wakeR)
		_ = unix.Close(b.wakeW)
		_ = unix.Close(b.kq)
	})
	return nil
}

func (b *kqueueBackend) loop() {
	events := make([]unix.Kevent_t, kqueueEventBufSize)
	for {
		n, err := b.wait(events, nil)
		if err != nil {
			b.reportError(err)
			return
		}
		if !b.handle(events[:n]) {
			return
		}
		flushes := b.takeFlushes()
		if len(flushes) == 0 {
			continue
		}
		if err := b.drain(events); err != nil {
			if !errors.Is(err, ErrClosed) {
				b.reportError(err)
			}
			return
		}
		for _, flushed := range flushes {
			close(flushed)
		}
	}
}

func (b *kqueueBackend) drain(events []unix.Kevent_t) error {
	for {
		n, err := b.wait(events, &kqueueNoWait)
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		if !b.handle(events[:n]) {
			return ErrClosed
		}
	}
}

func (b *kqueueBackend) wait(events []unix.Kevent_t, timeout *unix.Timespec) (int, error) {
	for {
		n, err := unix.Kevent(b.kq, nil, events, timeout)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf(errKqueueKevent, err)
		}
		return n, nil
	}
}

func (b *kqueueBackend) handle(events []unix.Kevent_t) bool {
	bt := &b.loopBatch
	b.mu.Lock()
	for i := range events {
		ev := &events[i]
		fd := int(ev.Ident) //nolint:gosec // idents are file descriptors
		if fd == b.wakeR {
			if b.drainWakeLocked() {
				b.mu.Unlock()
				return false
			}
			continue
		}
		node := b.nodes[fd]
		if node == nil {
			continue
		}
		if node.entries != nil {
			b.dirEventLocked(node, uint32(ev.Fflags), bt) //nolint:unconvert // Fflags differs in width across BSDs
		} else {
			b.fileEventLocked(node, uint32(ev.Fflags), bt) //nolint:unconvert // Fflags differs in width across BSDs
		}
	}
	b.flushChangesLocked(bt)
	b.closePendingLocked()
	b.mu.Unlock()
	return b.deliver(bt)
}

func (b *kqueueBackend) takeFlushes() []chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	flushes := b.flushes
	b.flushes = nil
	return flushes
}

func (b *kqueueBackend) flush() error {
	if b.pulled {
		b.pullMu.Lock()
		defer b.pullMu.Unlock()
		select {
		case <-b.done:
			return ErrClosed
		default:
		}
		return b.drain(b.pullEvents)
	}
	flushed := make(chan struct{})
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	b.flushes = append(b.flushes, flushed)
	_, _ = unix.Write(b.wakeW, kqueueWakeMsg)
	b.mu.Unlock()
	select {
	case <-flushed:
		return nil
	case <-b.done:
		return ErrClosed
	}
}

func (b *kqueueBackend) drainWakeLocked() bool {
	for {
		if n, err := unix.Read(b.wakeR, b.wakeBuf); n <= 0 || err != nil {
			break
		}
	}
	select {
	case <-b.done:
		return true
	default:
		return false
	}
}

func (b *kqueueBackend) closePendingLocked() {
	for _, fd := range b.closing {
		_ = unix.Close(fd)
	}
	b.closing = b.closing[:0]
}

func (b *kqueueBackend) wakeLoopLocked() {
	if len(b.closing) > 0 {
		_, _ = unix.Write(b.wakeW, kqueueWakeMsg)
	}
}

func (b *kqueueBackend) watch(roots []watchRoot, prune pruneFunc) error {
	return watchEach(roots, func(root watchRoot) error { return b.watchRoot(root, prune) })
}

func (b *kqueueBackend) watchRoot(root watchRoot, prune pruneFunc) error {
	var bt batch
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	err := b.syncRootLocked(root, prune, &bt)
	b.wakeLoopLocked()
	b.mu.Unlock()
	b.deliver(&bt)
	return err
}

func (b *kqueueBackend) syncRootLocked(root watchRoot, prune pruneFunc, bt *batch) error {
	b.gen++
	_, existed := b.roots[root.path]
	err := b.walkLocked(root.path, kqueueWalk{prune: prune, bt: bt, onFile: b.ignorePath, onDir: b.ignorePath})
	b.flushChangesLocked(bt)
	if err != nil {
		if !existed {
			b.releaseRootLocked(root.path)
		}
		return err
	}
	b.roots[root.path] = rootEntry{prune: prune, subtree: root.subtree}
	if existed {
		b.sweepLocked(root.path)
	}
	return nil
}

func (b *kqueueBackend) extend(root watchRoot, prune pruneFunc, regions []watchRegion) error {
	var bt batch
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	var err error
	if b.listsAllLocked(root.path, regions) {
		b.roots[root.path] = rootEntry{prune: prune, subtree: root.subtree}
		err = b.extendLocked(regions, kqueueWalk{prune: prune, bt: &bt, onFile: b.ignorePath, onDir: b.ignorePath})
	} else {
		err = b.syncRootLocked(root, prune, &bt)
	}
	b.wakeLoopLocked()
	b.mu.Unlock()
	b.deliver(&bt)
	return err
}

func (b *kqueueBackend) listsAllLocked(root string, regions []watchRegion) bool {
	if _, ok := b.roots[root]; !ok {
		return false
	}
	return !slices.ContainsFunc(regions, func(region watchRegion) bool {
		if node, ok := b.byPath[region.dir()]; ok && node.listed {
			return false
		}
		return region.kind != regionTree || !b.absentLocked(region.path)
	})
}

func (b *kqueueBackend) absentLocked(path string) bool {
	parent, ok := b.byPath[filepath.Dir(path)]
	if !ok || !parent.listed {
		return false
	}
	entry, ok := parent.entries[filepath.Base(path)]
	return !ok || entry.gone || !entry.isDir
}

func (b *kqueueBackend) extendLocked(regions []watchRegion, kw kqueueWalk) error {
	defer b.flushChangesLocked(kw.bt)
	queue := b.dirQueue[:0]
	defer func() { b.walkQueuedLocked(queue, kw) }()
	for _, region := range regions {
		dir, ok := b.byPath[region.dir()]
		if !ok || dir.entries == nil {
			continue
		}
		switch region.kind {
		case regionFile:
			if entry := dir.entries[filepath.Base(region.path)]; entry.regular && !entry.gone {
				b.watchFileLocked(region.path, kw.bt)
			}
		case regionDir:
			b.watchEntriesLocked(dir, kw)
		case regionTree:
			var err error
			if queue, err = b.listRootLocked(region.path, kw, queue); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *kqueueBackend) unwatch(roots []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, root := range roots {
		b.releaseRootLocked(root)
		delete(b.roots, root)
	}
	b.wakeLoopLocked()
}

func (b *kqueueBackend) releaseRootLocked(root string) {
	for path, node := range b.byPath {
		if isPathUnder(root, path) && !b.roots.ownedElsewhere(path, root) {
			b.removeNodeLocked(node)
		}
	}
}

func (b *kqueueBackend) addNodeLocked(path string, isDir bool, bt *batch) (*kqueueNode, error) {
	if node, ok := b.byPath[path]; ok {
		node.gen = b.gen
		return node, nil
	}
	fd, err := unix.Open(path, kqueueOpenFlags, 0)
	if err != nil {
		return nil, fmt.Errorf(errKqueueOpen, path, err)
	}
	node := &kqueueNode{fd: fd, path: path, gen: b.gen, submission: b.submission}
	notes := b.fileNotes
	if isDir {
		node.entries = make(map[string]kqueueEntry)
		notes = b.dirNotes
	}
	b.nodes[fd] = node
	b.byPath[path] = node
	b.changes = append(b.changes, unix.Kevent_t{Ident: uint64(fd), Filter: unix.EVFILT_VNODE, Flags: kqueueAddFlags | kqueueReceiptFlag, Fflags: notes}) //nolint:gosec // file descriptors are non-negative
	if len(b.changes) == cap(b.changes) {
		b.flushChangesLocked(bt)
	}
	return node, nil
}

func (b *kqueueBackend) watchFileLocked(path string, bt *batch) {
	if !b.hints.acceptsFile(path) {
		return
	}
	_, err := b.addNodeLocked(path, false, bt)
	bt.failUnlessGone(err)
}

func (b *kqueueBackend) watchPrunedDirLocked(path string, bt *batch) {
	if !b.hints.accepts(Attrib, path) {
		return
	}
	node, err := b.addNodeLocked(path, true, bt)
	if err != nil {
		bt.failUnlessGone(err)
		return
	}
	node.listed = false
	clear(node.entries)
}

func (b *kqueueBackend) watchEntriesLocked(dir *kqueueNode, kw kqueueWalk) {
	for name, entry := range dir.entries {
		if entry.gone {
			continue
		}
		path := joinPath(dir.path, name)
		switch {
		case entry.regular:
			b.watchFileLocked(path, kw.bt)
		case entry.isDir && kw.prune(path):
			b.watchPrunedDirLocked(path, kw.bt)
		}
	}
}

func (b *kqueueBackend) flushChangesLocked(bt *batch) {
	if len(b.changes) == 0 {
		return
	}
	kqueueRegister(b.kq, b.changes, b.receipts)
	for i := range b.changes {
		change := &b.changes[i]
		if change.Data == 0 {
			continue
		}
		fd := int(change.Ident) //nolint:gosec // idents are file descriptors
		if node := b.nodes[fd]; node != nil {
			bt.fail(fmt.Errorf(errKqueueRegister, node.path, syscall.Errno(change.Data))) //nolint:gosec // kevent data carries a non-negative errno
			b.removeNodeLocked(node)
		}
	}
	b.changes = b.changes[:0]
	b.submission++
}

func (b *kqueueBackend) registerLocked(node *kqueueNode, bt *batch) {
	if node.submission == b.submission {
		b.flushChangesLocked(bt)
	}
}

func (b *kqueueBackend) removeNodeLocked(node *kqueueNode) {
	b.closing = append(b.closing, node.fd)
	delete(b.nodes, node.fd)
	delete(b.byPath, node.path)
}

func (b *kqueueBackend) deleteTreeLocked(path string, isDir bool, bt *batch) {
	if node, ok := b.byPath[path]; ok {
		b.removeNodeLocked(node)
		for name, entry := range node.entries {
			b.deleteTreeLocked(joinPath(path, name), entry.isDir, bt)
		}
	}
	bt.add(path, Delete, isDir)
}

func (b *kqueueBackend) sweepLocked(root string) {
	for path, node := range b.byPath {
		if node.gen != b.gen && isPathUnder(root, path) && !b.roots.ownedElsewhere(path, root) {
			b.removeNodeLocked(node)
		}
	}
}

func (b *kqueueBackend) walkLocked(root string, kw kqueueWalk) error {
	queue, err := b.listRootLocked(root, kw, b.dirQueue[:0])
	if err != nil {
		return err
	}
	b.walkQueuedLocked(queue, kw)
	return nil
}

func (b *kqueueBackend) listRootLocked(root string, kw kqueueWalk, queue []*kqueueNode) ([]*kqueueNode, error) {
	queued := len(queue)
	queue, err := b.enterDirLocked(root, kw, queue)
	if err != nil || len(queue) == queued {
		return queue, err
	}
	return b.listDirLocked(queue[queued], kw, queue[:queued])
}

func (b *kqueueBackend) walkQueuedLocked(queue []*kqueueNode, kw kqueueWalk) {
	levelEnd := 0
	for next := 0; next < len(queue); next++ {
		if next == levelEnd {
			levelEnd = len(queue)
			slices.Reverse(queue[next:])
		}
		var err error
		queue, err = b.listDirLocked(queue[next], kw, queue)
		kw.bt.failUnlessGone(err)
	}
	clear(queue)
	b.dirQueue = queue[:0]
}

func (b *kqueueBackend) enterDirLocked(path string, kw kqueueWalk, queue []*kqueueNode) ([]*kqueueNode, error) {
	if kw.prune(path) {
		b.watchPrunedDirLocked(path, kw.bt)
		return queue, nil
	}
	node, err := b.addNodeLocked(path, true, kw.bt)
	if err != nil {
		return queue, err
	}
	return append(queue, node), nil
}

func (b *kqueueBackend) enterFoundDirLocked(path string, kw kqueueWalk, queue []*kqueueNode) []*kqueueNode {
	queue, err := b.enterDirLocked(path, kw, queue)
	kw.bt.failUnlessGone(err)
	return queue
}

func (b *kqueueBackend) listDirLocked(dir *kqueueNode, kw kqueueWalk, queue []*kqueueNode) ([]*kqueueNode, error) {
	if dir.listed {
		return b.remarkDirLocked(dir, kw, queue), nil
	}
	b.registerLocked(dir, kw.bt)
	dir.listed = true
	err := b.readDirLocked(dir.path, func(name string, isDir, regular bool) {
		path := joinPath(dir.path, name)
		dir.entries[name] = kqueueEntry{isDir: isDir, regular: regular, seen: b.gen}
		if !isDir {
			if regular {
				b.watchFileLocked(path, kw.bt)
			}
			kw.onFile(path)
			return
		}
		kw.onDir(path)
		queue = b.enterFoundDirLocked(path, kw, queue)
	})
	if err != nil {
		return queue, err
	}
	for name, entry := range dir.entries {
		if entry.seen != b.gen {
			delete(dir.entries, name)
		}
	}
	return queue, nil
}

func (b *kqueueBackend) remarkDirLocked(dir *kqueueNode, kw kqueueWalk, queue []*kqueueNode) []*kqueueNode {
	for name, entry := range dir.entries {
		if entry.gone {
			continue
		}
		path := joinPath(dir.path, name)
		switch {
		case entry.isDir:
			queue = b.enterFoundDirLocked(path, kw, queue)
		case entry.regular:
			b.watchFileLocked(path, kw.bt)
		}
	}
	return queue
}

func (b *kqueueBackend) readDirLocked(dir string, visit func(name string, isDir, regular bool)) error {
	f, err := os.Open(dir) //nolint:gosec // dir is a watched directory
	if err != nil {
		return fmt.Errorf(errKqueueReadDir, dir, err)
	}
	defer f.Close()
	for {
		entries, err := f.ReadDir(kqueueReadDirChunk)
		for _, entry := range entries {
			visit(entry.Name(), entry.IsDir(), entry.Type().IsRegular())
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf(errKqueueReadDir, dir, err)
		}
	}
}

func (b *kqueueBackend) dirEventLocked(node *kqueueNode, fflags uint32, bt *batch) {
	if fflags&kqueueGoneMask != 0 {
		b.dirGoneLocked(node, bt)
		return
	}
	if fflags&unix.NOTE_ATTRIB != 0 {
		bt.add(node.path, Attrib, true)
	}
	if fflags&kqueueWriteMask != 0 && node.listed {
		b.rescanLocked(node, bt)
	}
}

func (b *kqueueBackend) dirGoneLocked(node *kqueueNode, bt *batch) {
	path := node.path
	if _, isRoot := b.roots[path]; isRoot {
		b.deleteTreeLocked(path, true, bt)
		delete(b.roots, path)
		bt.addRootDeletion(path, scopeRootLost)
		return
	}
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR {
		if _, parentWatched := b.byPath[filepath.Dir(path)]; !parentWatched {
			b.deleteTreeLocked(path, true, bt)
		}
		return
	}
	prune, ok := b.roots.pruneFor(path)
	b.deleteTreeLocked(path, true, bt)
	if !ok {
		return
	}
	bt.add(path, Create, true)
	b.gen++
	bt.failUnlessGone(b.walkLocked(path, kqueueWalk{prune: prune, bt: bt, onFile: b.adoptFile, onDir: b.adoptDir}))
}

func (b *kqueueBackend) rescanLocked(dir *kqueueNode, bt *batch) {
	prune, ok := b.roots.pruneFor(dir.path)
	if !ok {
		return
	}
	b.gen++
	created := b.created[:0]
	err := b.readDirLocked(dir.path, func(name string, isDir, regular bool) {
		old, existed := dir.entries[name]
		dir.entries[name] = kqueueEntry{isDir: isDir, regular: regular, seen: b.gen}
		if existed && old.isDir == isDir && !old.gone {
			return
		}
		if existed {
			path := joinPath(dir.path, name)
			b.deleteTreeLocked(path, old.isDir, bt)
		}
		created = append(created, kqueueCreated{name: name, isDir: isDir, regular: regular})
	})
	if err != nil {
		clear(created)
		b.created = created[:0]
		bt.failUnlessGone(err)
		return
	}
	for name, entry := range dir.entries {
		if entry.seen == b.gen {
			continue
		}
		path := joinPath(dir.path, name)
		b.deleteTreeLocked(path, entry.isDir, bt)
		delete(dir.entries, name)
	}
	adopt := kqueueWalk{prune: prune, bt: bt, onFile: b.adoptFile, onDir: b.adoptDir}
	queue := b.dirQueue[:0]
	for _, c := range created {
		path := joinPath(dir.path, c.name)
		bt.add(path, Create, c.isDir)
		switch {
		case c.isDir:
			queue = b.enterFoundDirLocked(path, adopt, queue)
		case c.regular:
			b.watchFileLocked(path, bt)
		}
	}
	b.walkQueuedLocked(queue, adopt)
	clear(created)
	b.created = created[:0]
}

func (b *kqueueBackend) fileEventLocked(node *kqueueNode, fflags uint32, bt *batch) {
	path := node.path
	if fflags&kqueueGoneMask == 0 {
		bt.addKinds(path, kqueueKindBits.kinds(fflags), false)
		return
	}
	b.removeNodeLocked(node)
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err == nil && st.Mode&unix.S_IFMT == unix.S_IFREG {
		b.watchFileLocked(path, bt)
		bt.add(path, Modify, false)
		return
	}
	parent, ok := b.byPath[filepath.Dir(path)]
	if !ok || parent.entries == nil {
		return
	}
	name := filepath.Base(path)
	if entry, ok := parent.entries[name]; ok {
		entry.gone = true
		parent.entries[name] = entry
	}
}

func (bt *batch) failUnlessGone(err error) {
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		bt.fail(err)
	}
}

func kqueueErrno(err error) int64 {
	if errno, ok := errors.AsType[syscall.Errno](err); ok {
		return int64(errno) //nolint:gosec // errno values are small
	}
	return int64(unix.EINVAL)
}
