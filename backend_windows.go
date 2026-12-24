//go:build windows && !fsd_poll

package fsd

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	winNameMask          = windows.FILE_NOTIFY_CHANGE_FILE_NAME | windows.FILE_NOTIFY_CHANGE_DIR_NAME
	winModifyMask        = windows.FILE_NOTIFY_CHANGE_LAST_WRITE | windows.FILE_NOTIFY_CHANGE_SIZE
	winAttribMask        = windows.FILE_NOTIFY_CHANGE_ATTRIBUTES | windows.FILE_NOTIFY_CHANGE_SECURITY
	winOpenFlags         = windows.FILE_FLAG_BACKUP_SEMANTICS | windows.FILE_FLAG_OVERLAPPED
	winReadBufSize       = 64 * 1024
	winPathScratchSize   = 512
	winShortNameLimit    = 256
	winPortConcurrency   = math.MaxInt32
	winQuitKey           = 0
	winFlushKey          = 1
	winSettleKey         = 2
	winFirstRootKey      = 3
	winSettleLaps        = 3
	winWatchSubtree      = 1
	winWatchShallow      = 0
	winNotifyExtended    = 2
	winNoNextEntry       = 0
	winUTF16UnitSize     = 2
	winUTF16PairSize     = 2 * winUTF16UnitSize
	winExtNextOffset     = 0
	winExtActionOffset   = 4
	winExtWrittenOffset  = 16
	winExtChangedOffset  = 24
	winExtAttrsOffset    = 56
	winExtNameLenOffset  = 80
	winExtNameOffset     = 84
	winKernel32          = "kernel32.dll"
	winReadChangesExName = "ReadDirectoryChangesExW"
	errWinCreatePort     = "create completion port: %w"
	errWinCreateHandle   = "open %q for watching: %w"
	errWinAssociate      = "associate %q with completion port: %w"
	errWinRead           = "read directory changes for %q: %w"
	errWinWait           = "wait for directory changes: %w"
	errWinSettle         = "queue behind directory changes: %w"
)

const exactFlush = true

const backendName = "ReadDirectoryChangesExW"

const nestRoots = false

var winKindBits = kindBits{
	Modify: winModifyMask,
	Attrib: winAttribMask,
}

var supportedKinds = winKindBits.reported() | renameKinds

const winModifiedKinds = kindSet(1<<Modify | 1<<Attrib)

var procReadDirectoryChangesExW = windows.NewLazySystemDLL(winKernel32).NewProc(winReadChangesExName)

type winRoot struct {
	key       uintptr
	path      string
	handle    windows.Handle
	prune     pruneFunc
	subtree   bool
	mask      uint32
	ov        windows.Overlapped
	buf       []byte
	names     shortNames
	cancelled bool
}

type windowsBackend struct {
	sink
	mask      uint32
	modified  kindSet
	port      windows.Handle
	closeOnce sync.Once
	wg        sync.WaitGroup
	pullMu    sync.Mutex

	mu      sync.Mutex
	roots   map[uintptr]*winRoot
	byPath  map[string]*winRoot
	nextKey uintptr
	closed  bool
	pulled  bool
	flushes []chan struct{}

	spare     []byte
	scratch   []byte
	dirStack  []string
	loopBatch batch
	found     foundEntries
	laps      uint64
	settling  bool
}

func newBackend(hints kernelHints) (backend, error) {
	if err := procReadDirectoryChangesExW.Find(); err != nil {
		return nil, err
	}
	port, err := windows.CreateIoCompletionPort(windows.InvalidHandle, 0, 0, winPortConcurrency)
	if err != nil {
		return nil, fmt.Errorf(errWinCreatePort, err)
	}
	b := &windowsBackend{
		sink:      newSink(),
		mask:      winNameMask | winKindBits.mask(hints.kinds()),
		modified:  hints.kinds() & winModifiedKinds,
		port:      port,
		roots:     make(map[uintptr]*winRoot),
		byPath:    make(map[string]*winRoot),
		nextKey:   winFirstRootKey,
		spare:     make([]byte, winReadBufSize),
		scratch:   make([]byte, 0, winPathScratchSize),
		pulled:    hints.flushOnly(),
		loopBatch: batch{accepts: hints.accepts},
		found:     newFoundEntries(),
	}
	if !b.pulled {
		b.wg.Go(b.loop)
	}
	return b, nil
}

func (b *windowsBackend) close() error {
	b.closeOnce.Do(func() {
		close(b.done)
		b.mu.Lock()
		b.closed = true
		for _, r := range b.roots {
			b.cancelLocked(r)
		}
		b.mu.Unlock()
		_ = windows.PostQueuedCompletionStatus(b.port, 0, winQuitKey, nil)
		if b.pulled {
			b.releaseCancelled()
		}
		b.wg.Wait()
		_ = windows.CloseHandle(b.port)
	})
	return nil
}

func (b *windowsBackend) watch(roots []watchRoot, prune pruneFunc) error {
	return watchEach(roots, func(root watchRoot) error { return b.watchRoot(root, prune) })
}

func (b *windowsBackend) watchRoot(root watchRoot, prune pruneFunc) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	old, replaced := b.byPath[root.path]
	if replaced && old.subtree == root.subtree {
		old.prune = prune
		return nil
	}
	if err := b.openLocked(root, prune); err != nil {
		return err
	}
	if replaced {
		b.cancelLocked(old)
	}
	return nil
}

func (b *windowsBackend) extend(root watchRoot, prune pruneFunc, _ []watchRegion) error {
	return b.watchRoot(root, prune)
}

func (b *windowsBackend) openLocked(watched watchRoot, prune pruneFunc) error {
	root := watched.path
	name, err := windows.UTF16PtrFromString(root)
	if err != nil {
		return fmt.Errorf(errWinCreateHandle, root, err)
	}
	handle, err := windows.CreateFile(name, windows.FILE_LIST_DIRECTORY, winShareAll, nil, windows.OPEN_EXISTING, winOpenFlags, 0)
	if err != nil {
		return fmt.Errorf(errWinCreateHandle, root, err)
	}
	key := b.nextKey
	if _, err := windows.CreateIoCompletionPort(handle, b.port, key, 0); err != nil {
		_ = windows.CloseHandle(handle)
		return fmt.Errorf(errWinAssociate, root, err)
	}
	r := &winRoot{
		key:     key,
		path:    root,
		handle:  handle,
		prune:   prune,
		subtree: watched.subtree,
		mask:    b.mask,
		buf:     make([]byte, winReadBufSize),
		names:   newShortNames(longPath),
	}
	if err := r.read(); err != nil {
		_ = windows.CloseHandle(handle)
		return fmt.Errorf(errWinRead, root, err)
	}
	b.nextKey++
	b.roots[key] = r
	b.byPath[root] = r
	return nil
}

func (b *windowsBackend) unwatch(roots []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, root := range roots {
		if r, ok := b.byPath[root]; ok {
			b.cancelLocked(r)
		}
	}
}

func (b *windowsBackend) cancelLocked(r *winRoot) {
	if r.cancelled {
		return
	}
	r.cancelled = true
	b.unnameLocked(r)
	_ = windows.CancelIoEx(r.handle, &r.ov)
}

func (r *winRoot) watchSubtree() uintptr {
	if r.subtree {
		return winWatchSubtree
	}
	return winWatchShallow
}

func (r *winRoot) read() error {
	ok, _, err := syscall.SyscallN(procReadDirectoryChangesExW.Addr(),
		uintptr(r.handle),
		uintptr(unsafe.Pointer(&r.buf[0])), //nolint:gosec // the buffer stays referenced by r until its completion is dequeued
		uintptr(len(r.buf)),
		r.watchSubtree(),
		uintptr(r.mask),
		0,
		uintptr(unsafe.Pointer(&r.ov)), //nolint:gosec // the overlapped struct lives in r until its completion is dequeued
		0,
		winNotifyExtended,
	)
	if ok == 0 {
		return err
	}
	return nil
}

func (r *winRoot) readFailed(err error, bt *batch) {
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		bt.addRootDeletion(r.path, scopeRootLost)
		return
	}
	bt.fail(fmt.Errorf(errWinRead, r.path, err))
}

func (b *windowsBackend) loop() {
	quitting := false
	timeout := uint32(windows.INFINITE)
	var flushes []chan struct{}
	for {
		var n uint32
		var key uintptr
		var ov *windows.Overlapped
		err := windows.GetQueuedCompletionStatus(b.port, &n, &key, &ov, timeout)
		switch {
		case ov != nil:
			b.complete(key, n, err)
		case errors.Is(err, windows.WAIT_TIMEOUT):
			for _, flushed := range flushes {
				close(flushed)
			}
			flushes, timeout = nil, windows.INFINITE
		case err != nil:
			b.reportError(fmt.Errorf(errWinWait, err))
			return
		case key == winQuitKey:
			quitting = true
		case key == winFlushKey:
			flushes = append(flushes, b.takeFlushes()...)
			timeout = 0
		case key == winSettleKey:
			b.settle()
		}
		if quitting && b.rootCount() == 0 {
			return
		}
	}
}

func (b *windowsBackend) releaseCancelled() {
	b.pullMu.Lock()
	defer b.pullMu.Unlock()
	for b.rootCount() > 0 {
		var n uint32
		var key uintptr
		var ov *windows.Overlapped
		err := windows.GetQueuedCompletionStatus(b.port, &n, &key, &ov, windows.INFINITE)
		if ov == nil && err != nil {
			return
		}
		if ov != nil {
			b.complete(key, n, err)
		}
	}
}

func (b *windowsBackend) drain() error {
	b.pullMu.Lock()
	defer b.pullMu.Unlock()
	select {
	case <-b.done:
		return ErrClosed
	default:
	}
	for {
		var n uint32
		var key uintptr
		var ov *windows.Overlapped
		err := windows.GetQueuedCompletionStatus(b.port, &n, &key, &ov, 0)
		switch {
		case ov != nil:
			b.complete(key, n, err)
		case errors.Is(err, windows.WAIT_TIMEOUT):
			return nil
		case err != nil:
			return fmt.Errorf(errWinWait, err)
		case key == winSettleKey:
			b.settle()
		}
	}
}

func (b *windowsBackend) takeFlushes() []chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	flushes := b.flushes
	b.flushes = nil
	return flushes
}

func (b *windowsBackend) flush() error {
	if b.pulled {
		return b.drain()
	}
	flushed := make(chan struct{})
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	b.flushes = append(b.flushes, flushed)
	b.mu.Unlock()
	if err := windows.PostQueuedCompletionStatus(b.port, 0, winFlushKey, nil); err != nil {
		return fmt.Errorf(errWinWait, err)
	}
	select {
	case <-flushed:
		return nil
	case <-b.done:
		return ErrClosed
	}
}

func (b *windowsBackend) rootCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.roots)
}

func (b *windowsBackend) complete(key uintptr, n uint32, ioErr error) {
	b.collect(key, n, ioErr, &b.loopBatch)
	b.finish(&b.loopBatch)
}

func (b *windowsBackend) settle() {
	b.settling = false
	b.laps++
	b.found.release(b.laps, &b.loopBatch)
	b.finish(&b.loopBatch)
}

func (b *windowsBackend) finish(bt *batch) {
	if b.found.pending() && !b.settling {
		if err := windows.PostQueuedCompletionStatus(b.port, 0, winSettleKey, nil); err != nil {
			bt.fail(fmt.Errorf(errWinSettle, err))
			b.found.release(math.MaxUint64, bt)
		} else {
			b.settling = true
		}
	}
	b.deliver(bt)
}

func (b *windowsBackend) collect(key uintptr, n uint32, ioErr error, bt *batch) {
	b.mu.Lock()
	r := b.roots[key]
	if r == nil {
		b.mu.Unlock()
		return
	}
	if b.closed || ioErr != nil {
		b.releaseLocked(r)
		b.mu.Unlock()
		if !r.cancelled {
			r.readFailed(ioErr, bt)
		}
		return
	}
	var readErr error
	filled := r.buf[:n]
	r.buf, b.spare = b.spare, r.buf
	if r.cancelled {
		b.releaseLocked(r)
	} else if readErr = r.read(); readErr != nil {
		b.releaseLocked(r)
	}
	prune := r.prune
	b.mu.Unlock()
	if n == 0 {
		clear(r.names.resolved)
		bt.fail(ErrOverflow)
	} else {
		b.parse(r.path, &r.names, prune, filled, bt)
	}
	if readErr != nil {
		r.readFailed(readErr, bt)
	}
}

func (b *windowsBackend) releaseLocked(r *winRoot) {
	_ = windows.CloseHandle(r.handle)
	delete(b.roots, r.key)
	b.unnameLocked(r)
}

func (b *windowsBackend) unnameLocked(r *winRoot) {
	if b.byPath[r.path] == r {
		delete(b.byPath, r.path)
	}
}

func (b *windowsBackend) parse(root string, names *shortNames, prune pruneFunc, buf []byte, bt *batch) {
	defer names.endBatch()
	for off := 0; off+winExtNameOffset <= len(buf); {
		rec := buf[off:]
		next := binary.LittleEndian.Uint32(rec[winExtNextOffset:])
		action := binary.LittleEndian.Uint32(rec[winExtActionOffset:])
		isDir := binary.LittleEndian.Uint32(rec[winExtAttrsOffset:])&windows.FILE_ATTRIBUTE_DIRECTORY != 0
		nameLen := int(binary.LittleEndian.Uint32(rec[winExtNameLenOffset:]))
		if winExtNameOffset+nameLen > len(rec) {
			return
		}
		b.scratch = appendUTF16Path(b.scratch[:0], root, rec[winExtNameOffset:winExtNameOffset+nameLen])
		reported := string(b.scratch)
		path := names.expandBelow(root, reported)
		if b.found.pending() {
			b.found.reveal(filepath.Dir(path), bt)
		}
		switch action {
		case windows.FILE_ACTION_ADDED, windows.FILE_ACTION_RENAMED_NEW_NAME:
			arrived := Create
			if action == windows.FILE_ACTION_RENAMED_NEW_NAME {
				arrived = MoveIn
			}
			found := b.found.claim(path, bt)
			bt.add(path, arrived, isDir)
			if isDir && (!found || arrived == MoveIn) {
				b.adoptTree(path, prune, bt)
			}
		case windows.FILE_ACTION_REMOVED:
			names.forget(reported, path)
			b.found.reveal(path, bt)
			bt.add(path, Delete, isDir)
			b.found.depart(path)
		case windows.FILE_ACTION_RENAMED_OLD_NAME:
			names.forget(reported, path)
			b.found.reveal(path, bt)
			bt.add(path, MoveOut, isDir)
			b.found.depart(path)
		case windows.FILE_ACTION_MODIFIED:
			if kinds := b.modifiedKinds(rec).reportable(isDir); kinds != 0 {
				b.found.reveal(path, bt)
				bt.addKinds(path, kinds, isDir)
			}
		}
		if next == winNoNextEntry {
			return
		}
		off += int(next)
	}
}

func (b *windowsBackend) adoptTree(dir string, prune pruneFunc, bt *batch) {
	b.found.depart(dir)
	b.dirStack = adoptTree(dir, prune, b.found.hold, bt, b.dirStack)
	b.found.seal(b.laps + winSettleLaps)
}

func (b *windowsBackend) modifiedKinds(rec []byte) kindSet {
	if b.modified != winModifiedKinds {
		return b.modified
	}
	if binary.LittleEndian.Uint64(rec[winExtChangedOffset:]) != binary.LittleEndian.Uint64(rec[winExtWrittenOffset:]) {
		return 1 << Attrib
	}
	return 1 << Modify
}

func appendUTF16Path(dst []byte, root string, name []byte) []byte {
	dst = append(dst, root...)
	if len(root) > 0 && root[len(root)-1] != pathSep {
		dst = append(dst, pathSep)
	}
	for i := 0; i+1 < len(name); i += winUTF16UnitSize {
		r := rune(binary.LittleEndian.Uint16(name[i:]))
		if utf16.IsSurrogate(r) && i+winUTF16PairSize <= len(name) {
			r = utf16.DecodeRune(r, rune(binary.LittleEndian.Uint16(name[i+winUTF16UnitSize:])))
			i += winUTF16UnitSize
		}
		dst = utf8.AppendRune(dst, r)
	}
	return dst
}

type shortNames struct {
	lookup     func(path string) (string, error)
	resolved   map[string]string
	unresolved map[string]string
}

func newShortNames(lookup func(path string) (string, error)) shortNames {
	return shortNames{lookup: lookup, resolved: make(map[string]string), unresolved: make(map[string]string)}
}

func (s *shortNames) expandBelow(root, path string) string {
	below, _ := relUnder(root, path, pathSep)
	last := strings.LastIndexByte(below, shortNameMark)
	if last < 0 {
		return path
	}
	end := len(path)
	if rest := strings.IndexByte(below[last:], pathSep); rest >= 0 {
		end += last + rest - len(below)
	}
	return s.expandPrefix(root, path[:end]) + path[end:]
}

func (s *shortNames) expandPrefix(root, prefix string) string {
	if long, ok := s.resolved[prefix]; ok {
		return long
	}
	if long, ok := s.unresolved[prefix]; ok {
		return long
	}
	long, err := s.lookup(prefix)
	if err != nil {
		long = prefix
		if parent := filepath.Dir(prefix); !samePath(parent, root) {
			long = joinPath(s.expandBelow(root, parent), filepath.Base(prefix))
		}
		s.unresolved[prefix] = long
		return long
	}
	below, _ := relUnder(root, prefix, pathSep)
	names := strings.Split(long, string(pathSep))
	long = root
	for _, name := range names[len(names)-strings.Count(below, string(pathSep))-1:] {
		long = joinPath(long, name)
	}
	if len(s.resolved) == winShortNameLimit {
		clear(s.resolved)
	}
	s.resolved[prefix] = long
	return long
}

func (s *shortNames) forget(reported, expanded string) {
	maps.DeleteFunc(s.resolved, func(short, long string) bool {
		return isPathUnder(reported, short) || isPathUnder(expanded, long)
	})
}

func (s *shortNames) endBatch() { clear(s.unresolved) }
