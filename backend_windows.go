//go:build windows

package fsd

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"unicode/utf16"
	"unicode/utf8"

	"golang.org/x/sys/windows"
)

const (
	winWatchMask        = windows.FILE_NOTIFY_CHANGE_FILE_NAME | windows.FILE_NOTIFY_CHANGE_DIR_NAME | windows.FILE_NOTIFY_CHANGE_LAST_WRITE | windows.FILE_NOTIFY_CHANGE_SIZE | windows.FILE_NOTIFY_CHANGE_CREATION
	winReadBufSize      = 64 * 1024
	winPathScratchSlack = 64
	winNotifyHeaderSize = 12
	winNextOffsetSize   = 4
	winActionSize       = 4
	winNameLenSize      = 4
	winUTF16UnitSize    = 2
	winStopEventIndex   = windows.WAIT_OBJECT_0 + 1
	winNoNextEntry      = 0
	winEmptyNotify      = 0
	errWinCreateHandle  = "open %q for watching: %w"
	errWinCreateEvent   = "create watch event: %w"
	errWinRead          = "read directory changes for %q: %w"
	errWinWait          = "wait for directory changes for %q: %w"
	errWinOverlapped    = "get overlapped result for %q: %w"
	errWinWalk          = "scan %q: %w"
)

type winRoot struct {
	path     string
	handle   windows.Handle
	stop     windows.Handle
	done     chan struct{}
	stopOnce sync.Once
}

type windowsBackend struct {
	out      chan rawEvent
	errs     chan error
	done     chan struct{}
	closeOne sync.Once
	wg       sync.WaitGroup

	mu     sync.Mutex
	roots  map[string]*winRoot
	dirs   map[string]struct{}
	closed bool
}

func newBackend() (backend, error) {
	return &windowsBackend{
		out:   make(chan rawEvent, backendEventBuffer),
		errs:  make(chan error, defaultErrorBuffer),
		done:  make(chan struct{}),
		roots: make(map[string]*winRoot),
		dirs:  make(map[string]struct{}),
	}, nil
}

func (b *windowsBackend) events() <-chan rawEvent { return b.out }

func (b *windowsBackend) errors() <-chan error { return b.errs }

func (b *windowsBackend) close() error {
	b.closeOne.Do(func() {
		close(b.done)
		b.mu.Lock()
		roots := make([]*winRoot, 0, len(b.roots))
		for _, r := range b.roots {
			roots = append(roots, r)
		}
		b.roots = make(map[string]*winRoot)
		b.closed = true
		b.mu.Unlock()
		for _, r := range roots {
			b.stopRoot(r)
		}
		b.wg.Wait()
		close(b.out)
		close(b.errs)
	})
	return nil
}

func (b *windowsBackend) stopRoot(r *winRoot) {
	r.stopOnce.Do(func() {
		_ = windows.SetEvent(r.stop)
		<-r.done
		_ = windows.CloseHandle(r.stop)
		_ = windows.CloseHandle(r.handle)
	})
}

func (b *windowsBackend) watch(root string, _ pruneFunc) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	if _, exists := b.roots[root]; exists {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	ptr, err := windows.UTF16PtrFromString(root)
	if err != nil {
		return fmt.Errorf(errWinCreateHandle, root, err)
	}
	handle, err := windows.CreateFile(ptr, windows.FILE_LIST_DIRECTORY, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		return fmt.Errorf(errWinCreateHandle, root, err)
	}
	stop, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		_ = windows.CloseHandle(handle)
		return fmt.Errorf(errWinCreateEvent, err)
	}
	r := &winRoot{path: root, handle: handle, stop: stop, done: make(chan struct{})}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_ = windows.CloseHandle(stop)
		_ = windows.CloseHandle(handle)
		return ErrClosed
	}
	if _, exists := b.roots[root]; exists {
		b.mu.Unlock()
		_ = windows.CloseHandle(stop)
		_ = windows.CloseHandle(handle)
		return nil
	}
	b.roots[root] = r
	b.mu.Unlock()
	walkErr := b.recordDirs(root)
	if walkErr != nil {
		b.mu.Lock()
		delete(b.roots, root)
		b.mu.Unlock()
		_ = windows.CloseHandle(stop)
		_ = windows.CloseHandle(handle)
		return walkErr
	}
	b.wg.Add(1)
	go b.runRoot(r)
	return nil
}

func (b *windowsBackend) refresh(root string, _ pruneFunc) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	if _, exists := b.roots[root]; !exists {
		return nil
	}
	return nil
}

func (b *windowsBackend) unwatch(root string) error {
	b.mu.Lock()
	r, exists := b.roots[root]
	if exists {
		delete(b.roots, root)
		b.forgetDirsLocked(root)
	}
	b.mu.Unlock()
	if exists {
		b.stopRoot(r)
	}
	return nil
}

func (b *windowsBackend) recordDirs(root string) error {
	var dirs []string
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
		if d.IsDir() {
			dirs = append(dirs, filepath.Clean(path))
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf(errWinWalk, root, err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, dir := range dirs {
		b.dirs[dir] = struct{}{}
	}
	return nil
}

func (b *windowsBackend) forgetDirsLocked(root string) {
	for dir := range b.dirs {
		if isPathUnder(root, dir) {
			delete(b.dirs, dir)
		}
	}
}

func (b *windowsBackend) reportError(err error) {
	select {
	case b.errs <- err:
	case <-b.done:
	}
}

func (b *windowsBackend) emit(ev rawEvent) bool {
	select {
	case b.out <- ev:
		return true
	case <-b.done:
		return false
	}
}

func (b *windowsBackend) runRoot(r *winRoot) {
	defer b.wg.Done()
	defer close(r.done)
	ev, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		b.reportError(fmt.Errorf(errWinCreateEvent, err))
		return
	}
	defer windows.CloseHandle(ev)
	ov := &windows.Overlapped{HEvent: ev}
	buf := make([]byte, winReadBufSize)
	scratch := make([]byte, 0, len(r.path)+winPathScratchSlack)
	for {
		_ = windows.ResetEvent(ev)
		var retlen uint32
		readErr := windows.ReadDirectoryChanges(r.handle, &buf[0], uint32(len(buf)), true, winWatchMask, &retlen, ov, 0)
		if readErr != nil && !errors.Is(readErr, syscall.Errno(windows.ERROR_IO_PENDING)) {
			b.reportError(fmt.Errorf(errWinRead, r.path, readErr))
			return
		}
		if readErr == nil {
			if retlen == winEmptyNotify {
				b.reportError(ErrOverflow)
				continue
			}
			if !b.processBuffer(r.path, buf[:retlen], &scratch) {
				return
			}
			continue
		}
		index, waitErr := windows.WaitForMultipleObjects([]windows.Handle{ev, r.stop}, false, windows.INFINITE)
		if waitErr != nil {
			b.reportError(fmt.Errorf(errWinWait, r.path, waitErr))
			return
		}
		if index == winStopEventIndex {
			_ = windows.CancelIoEx(r.handle, ov)
			var cancelled uint32
			_ = windows.GetOverlappedResult(r.handle, ov, &cancelled, true)
			return
		}
		var n uint32
		if err := windows.GetOverlappedResult(r.handle, ov, &n, false); err != nil {
			b.reportError(fmt.Errorf(errWinOverlapped, r.path, err))
			return
		}
		if n == winEmptyNotify {
			b.reportError(ErrOverflow)
			continue
		}
		if !b.processBuffer(r.path, buf[:n], &scratch) {
			return
		}
	}
}

func (b *windowsBackend) processBuffer(root string, buf []byte, scratch *[]byte) bool {
	type pendingRename struct {
		path  string
		isDir bool
	}
	var pending *pendingRename
	for off := 0; off+winNotifyHeaderSize <= len(buf); {
		next := binary.LittleEndian.Uint32(buf[off:])
		action := binary.LittleEndian.Uint32(buf[off+winNextOffsetSize:])
		nameLen := binary.LittleEndian.Uint32(buf[off+winActionSize+winNextOffsetSize:])
		nameStart := off + winNotifyHeaderSize
		if nameStart+int(nameLen) > len(buf) {
			break
		}
		name := appendUTF16Path((*scratch)[:0], root, buf[nameStart:nameStart+int(nameLen)])
		path := string(name)
		*scratch = name[:0]
		switch action {
		case windows.FILE_ACTION_ADDED:
			isDir := b.isOrAddDir(path, true)
			if !b.emit(rawEvent{path: path, kind: Create, isDir: isDir}) {
				return false
			}
		case windows.FILE_ACTION_REMOVED:
			isDir := b.removeDir(path)
			if !b.emit(rawEvent{path: path, kind: Delete, isDir: isDir}) {
				return false
			}
		case windows.FILE_ACTION_MODIFIED:
			isDir := b.isDir(path)
			if !b.emit(rawEvent{path: path, kind: Modify, isDir: isDir}) {
				return false
			}
		case windows.FILE_ACTION_RENAMED_OLD_NAME:
			isDir := b.removeDir(path)
			pending = &pendingRename{path: path, isDir: isDir}
		case windows.FILE_ACTION_RENAMED_NEW_NAME:
			isDir := false
			if pending != nil {
				isDir = pending.isDir
				if !b.emit(rawEvent{path: pending.path, kind: Delete, isDir: pending.isDir}) {
					return false
				}
				if pending.isDir {
					b.renameDir(path, pending.path)
				}
				pending = nil
			} else if info, err := os.Stat(path); err == nil && info.IsDir() {
				isDir = true
			}
			if isDir {
				b.addDir(path)
			}
			if !b.emit(rawEvent{path: path, kind: Create, isDir: isDir}) {
				return false
			}
		}
		if next == winNoNextEntry {
			break
		}
		off += int(next)
	}
	if pending != nil {
		if !b.emit(rawEvent{path: pending.path, kind: Delete, isDir: pending.isDir}) {
			return false
		}
	}
	return true
}

func appendUTF16Path(dst []byte, root string, b []byte) []byte {
	dst = append(dst, root...)
	if len(root) > 0 && root[len(root)-1] != pathSeparator[0] {
		dst = append(dst, pathSeparator[0])
	}
	for i := 0; i+1 < len(b); i += winUTF16UnitSize {
		u := binary.LittleEndian.Uint16(b[i:])
		r := rune(u)
		if utf16.IsSurrogate(r) && i+3 < len(b) {
			u2 := binary.LittleEndian.Uint16(b[i+winUTF16UnitSize:])
			r = utf16.DecodeRune(r, rune(u2))
			i += winUTF16UnitSize
		}
		dst = utf8.AppendRune(dst, r)
	}
	return dst
}

func (b *windowsBackend) isDir(path string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.dirs[filepath.Clean(path)]
	return ok
}

func (b *windowsBackend) isOrAddDir(path string, statIfMissing bool) bool {
	clean := filepath.Clean(path)
	b.mu.Lock()
	_, ok := b.dirs[clean]
	b.mu.Unlock()
	if ok {
		return true
	}
	if !statIfMissing {
		return false
	}
	info, err := os.Stat(path)
	if err != nil || !info.IsDir() {
		return false
	}
	b.addDir(clean)
	return true
}

func (b *windowsBackend) addDir(path string) {
	b.mu.Lock()
	b.dirs[filepath.Clean(path)] = struct{}{}
	b.mu.Unlock()
}

func (b *windowsBackend) removeDir(path string) bool {
	clean := filepath.Clean(path)
	b.mu.Lock()
	_, ok := b.dirs[clean]
	delete(b.dirs, clean)
	b.mu.Unlock()
	return ok
}

func (b *windowsBackend) renameDir(newPath, oldPath string) {
	oldClean := filepath.Clean(oldPath)
	newClean := filepath.Clean(newPath)
	b.mu.Lock()
	defer b.mu.Unlock()
	prefix := oldClean + pathSeparator
	moved := make(map[string]struct{})
	for dir := range b.dirs {
		if dir == oldClean || strings.HasPrefix(dir, prefix) {
			moved[newClean+strings.TrimPrefix(dir, oldClean)] = struct{}{}
			delete(b.dirs, dir)
		}
	}
	for dir := range moved {
		b.dirs[dir] = struct{}{}
	}
	b.dirs[newClean] = struct{}{}
}
