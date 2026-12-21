//go:build windows && !fsd_poll

package fsd

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	winWatchMask         = windows.FILE_NOTIFY_CHANGE_FILE_NAME | windows.FILE_NOTIFY_CHANGE_DIR_NAME | windows.FILE_NOTIFY_CHANGE_LAST_WRITE | windows.FILE_NOTIFY_CHANGE_SIZE
	winShareAll          = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE
	winOpenFlags         = windows.FILE_FLAG_BACKUP_SEMANTICS | windows.FILE_FLAG_OVERLAPPED
	winReadBufSize       = 64 * 1024
	winPathScratchSize   = 512
	winReadDirChunk      = 256
	winQuitKey           = 0
	winFirstRootKey      = 1
	winWatchSubtree      = 1
	winNotifyExtended    = 2
	winNoNextEntry       = 0
	winUTF16UnitSize     = 2
	winExtNextOffset     = 0
	winExtActionOffset   = 4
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
	errWinWalk           = "scan %q: %w"
)

var procReadDirectoryChangesExW = windows.NewLazySystemDLL(winKernel32).NewProc(winReadChangesExName)

type winRoot struct {
	key       uintptr
	path      string
	handle    windows.Handle
	prune     pruneFunc
	ov        windows.Overlapped
	bufs      [2][]byte
	active    int
	cancelled bool
}

type windowsBackend struct {
	sink
	port      windows.Handle
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu      sync.Mutex
	roots   map[uintptr]*winRoot
	byPath  map[string]*winRoot
	nextKey uintptr
	closed  bool

	scratch   []byte
	dirStack  []string
	loopBatch batch
}

func newBackend() (backend, error) {
	if err := procReadDirectoryChangesExW.Find(); err != nil {
		return nil, err
	}
	port, err := windows.CreateIoCompletionPort(windows.InvalidHandle, 0, 0, 1)
	if err != nil {
		return nil, fmt.Errorf(errWinCreatePort, err)
	}
	b := &windowsBackend{
		sink:    newSink(),
		port:    port,
		roots:   make(map[uintptr]*winRoot),
		byPath:  make(map[string]*winRoot),
		nextKey: winFirstRootKey,
		scratch: make([]byte, 0, winPathScratchSize),
	}
	b.wg.Go(b.loop)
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
		b.wg.Wait()
		_ = windows.CloseHandle(b.port)
	})
	return nil
}

func (b *windowsBackend) watch(root string, prune pruneFunc) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	if r, ok := b.byPath[root]; ok {
		r.prune = prune
		return nil
	}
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
		key:    key,
		path:   root,
		handle: handle,
		prune:  prune,
		bufs:   [2][]byte{make([]byte, winReadBufSize), make([]byte, winReadBufSize)},
	}
	if err := r.read(); err != nil {
		_ = windows.CloseHandle(handle)
		return err
	}
	b.nextKey++
	b.roots[key] = r
	b.byPath[root] = r
	return nil
}

func (b *windowsBackend) unwatch(root string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if r, ok := b.byPath[root]; ok {
		b.cancelLocked(r)
	}
}

func (b *windowsBackend) cancelLocked(r *winRoot) {
	if r.cancelled {
		return
	}
	r.cancelled = true
	delete(b.byPath, r.path)
	_ = windows.CancelIoEx(r.handle, &r.ov)
}

func (r *winRoot) read() error {
	buf := r.bufs[r.active]
	ok, _, err := syscall.SyscallN(procReadDirectoryChangesExW.Addr(),
		uintptr(r.handle),
		uintptr(unsafe.Pointer(&buf[0])), //nolint:gosec // the buffer stays referenced by r until its completion is dequeued
		uintptr(len(buf)),
		winWatchSubtree,
		winWatchMask,
		0,
		uintptr(unsafe.Pointer(&r.ov)), //nolint:gosec // the overlapped struct lives in r until its completion is dequeued
		0,
		winNotifyExtended,
	)
	if ok == 0 {
		return fmt.Errorf(errWinRead, r.path, err)
	}
	return nil
}

func (b *windowsBackend) loop() {
	defer close(b.out)
	defer close(b.errs)
	quitting := false
	for {
		var n uint32
		var key uintptr
		var ov *windows.Overlapped
		err := windows.GetQueuedCompletionStatus(b.port, &n, &key, &ov, windows.INFINITE)
		switch {
		case ov != nil:
			b.complete(key, n, err)
		case err != nil:
			b.reportError(fmt.Errorf(errWinWait, err))
			return
		case key == winQuitKey:
			quitting = true
		}
		if quitting && b.rootCount() == 0 {
			return
		}
	}
}

func (b *windowsBackend) rootCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.roots)
}

func (b *windowsBackend) complete(key uintptr, n uint32, ioErr error) {
	bt := &b.loopBatch
	b.mu.Lock()
	r := b.roots[key]
	if r == nil {
		b.mu.Unlock()
		return
	}
	if r.cancelled || ioErr != nil {
		b.releaseLocked(r)
		b.mu.Unlock()
		if !r.cancelled {
			b.reportError(fmt.Errorf(errWinRead, r.path, ioErr))
		}
		return
	}
	filled := r.bufs[r.active][:n]
	r.active ^= 1
	if err := r.read(); err != nil {
		bt.fail(err)
		b.cancelLocked(r)
	}
	prune := r.prune
	b.mu.Unlock()
	if n == 0 {
		bt.fail(ErrOverflow)
	} else {
		b.parse(r.path, prune, filled, bt)
	}
	b.deliver(bt)
}

func (b *windowsBackend) releaseLocked(r *winRoot) {
	_ = windows.CloseHandle(r.handle)
	delete(b.roots, r.key)
	if b.byPath[r.path] == r {
		delete(b.byPath, r.path)
	}
}

func (b *windowsBackend) parse(root string, prune pruneFunc, buf []byte, bt *batch) {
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
		path := string(b.scratch)
		switch action {
		case windows.FILE_ACTION_ADDED, windows.FILE_ACTION_RENAMED_NEW_NAME:
			bt.add(path, Create, isDir)
			if isDir {
				b.adoptTree(path, prune, bt)
			}
		case windows.FILE_ACTION_REMOVED, windows.FILE_ACTION_RENAMED_OLD_NAME:
			bt.add(path, Delete, isDir)
		case windows.FILE_ACTION_MODIFIED:
			if !isDir {
				bt.add(path, Modify, false)
			}
		}
		if next == winNoNextEntry {
			return
		}
		off += int(next)
	}
}

func (b *windowsBackend) adoptTree(root string, prune pruneFunc, bt *batch) {
	if prune(root) {
		return
	}
	stack := append(b.dirStack[:0], root)
	for len(stack) > 0 {
		dir := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		var err error
		stack, err = adoptDir(dir, prune, bt, stack)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			bt.fail(fmt.Errorf(errWinWalk, dir, err))
		}
	}
	b.dirStack = stack[:0]
}

func adoptDir(dir string, prune pruneFunc, bt *batch, stack []string) ([]string, error) {
	f, err := os.Open(dir) //nolint:gosec // dir lies under a watched root
	if err != nil {
		return stack, err
	}
	defer f.Close()
	for {
		entries, err := f.ReadDir(winReadDirChunk)
		for _, entry := range entries {
			path := dir + string(pathSep) + entry.Name()
			isDir := entry.IsDir()
			bt.add(path, Create, isDir)
			if isDir && !prune(path) {
				stack = append(stack, path)
			}
		}
		if err == io.EOF {
			return stack, nil
		}
		if err != nil {
			return stack, err
		}
	}
}

func appendUTF16Path(dst []byte, root string, name []byte) []byte {
	dst = append(dst, root...)
	if len(root) > 0 && root[len(root)-1] != pathSep {
		dst = append(dst, pathSep)
	}
	for i := 0; i+1 < len(name); i += winUTF16UnitSize {
		r := rune(binary.LittleEndian.Uint16(name[i:]))
		if utf16.IsSurrogate(r) && i+3 < len(name) {
			r = utf16.DecodeRune(r, rune(binary.LittleEndian.Uint16(name[i+winUTF16UnitSize:])))
			i += winUTF16UnitSize
		}
		dst = utf8.AppendRune(dst, r)
	}
	return dst
}
