//go:build linux

package fsd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	inotifyInitFlags     = unix.IN_CLOEXEC | unix.IN_NONBLOCK
	inotifyPipeFlags     = unix.O_CLOEXEC | unix.O_NONBLOCK
	inotifyWatchMask     = unix.IN_MODIFY | unix.IN_CREATE | unix.IN_DELETE | unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_DELETE_SELF | unix.IN_MOVE_SELF | unix.IN_ONLYDIR | unix.IN_EXCL_UNLINK
	inotifyEventHdrSize  = 16
	inotifyUint32Size    = 4
	inotifyReadBufSize   = 64 * 1024
	inotifyWakeByte      = byte(0)
	errInotifyAddWatch   = "inotify add watch %q: %w"
	errInotifyPoll       = "poll inotify fd: %w"
	errInotifyRead       = "read inotify fd: %w"
	errInotifyCreateBase = "create inotify instance: %w"
	errInotifyPipe       = "create inotify wake pipe: %w"
)

type inotifyBackend struct {
	fd       int
	wakeR    int
	wakeW    int
	out      chan rawEvent
	errs     chan error
	done     chan struct{}
	closeOne sync.Once
	wg       sync.WaitGroup

	mu       sync.Mutex
	wdToPath map[int32]string
	pathToWd map[string]int32
	roots    map[string]pruneFunc
	closed   bool
	evBuf    []rawEvent
	errBuf   []error
}

func newBackend() (backend, error) {
	fd, err := unix.InotifyInit1(inotifyInitFlags)
	if err != nil {
		return nil, fmt.Errorf(errInotifyCreateBase, err)
	}
	pipe := make([]int, 2)
	if err := unix.Pipe2(pipe, inotifyPipeFlags); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf(errInotifyPipe, err)
	}
	b := &inotifyBackend{
		fd:       fd,
		wakeR:    pipe[0],
		wakeW:    pipe[1],
		out:      make(chan rawEvent, backendEventBuffer),
		errs:     make(chan error, defaultErrorBuffer),
		done:     make(chan struct{}),
		wdToPath: make(map[int32]string),
		pathToWd: make(map[string]int32),
		roots:    make(map[string]pruneFunc),
	}
	b.wg.Add(1)
	go b.loop()
	return b, nil
}

func (b *inotifyBackend) events() <-chan rawEvent { return b.out }

func (b *inotifyBackend) errors() <-chan error { return b.errs }

func (b *inotifyBackend) close() error {
	b.closeOne.Do(func() {
		close(b.done)
		b.mu.Lock()
		b.closed = true
		b.mu.Unlock()
		_, _ = unix.Write(b.wakeW, []byte{inotifyWakeByte})
		b.wg.Wait()
		_ = unix.Close(b.fd)
		_ = unix.Close(b.wakeR)
		_ = unix.Close(b.wakeW)
	})
	return nil
}

func (b *inotifyBackend) loop() {
	defer b.wg.Done()
	defer close(b.out)
	defer close(b.errs)
	fds := []unix.PollFd{
		{Fd: int32(b.fd), Events: unix.POLLIN},    //nolint:gosec // file descriptors fit in int32
		{Fd: int32(b.wakeR), Events: unix.POLLIN}, //nolint:gosec // file descriptors fit in int32
	}
	buf := make([]byte, inotifyReadBufSize)
	for {
		_, err := unix.Poll(fds, -1)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			b.reportError(fmt.Errorf(errInotifyPoll, err))
			return
		}
		if fds[1].Revents != 0 {
			return
		}
		if fds[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 && fds[0].Revents&unix.POLLIN == 0 {
			return
		}
		if fds[0].Revents&unix.POLLIN == 0 {
			continue
		}
		for {
			n, readErr := unix.Read(b.fd, buf)
			if errors.Is(readErr, unix.EINTR) {
				continue
			}
			if errors.Is(readErr, unix.EAGAIN) || errors.Is(readErr, unix.EWOULDBLOCK) {
				break
			}
			if readErr != nil {
				b.reportError(fmt.Errorf(errInotifyRead, readErr))
				return
			}
			if n == 0 {
				break
			}
			if !b.process(buf[:n]) {
				return
			}
		}
	}
}

func (b *inotifyBackend) reportError(err error) {
	select {
	case b.errs <- err:
	case <-b.done:
	}
}

func (b *inotifyBackend) emitAll(events []rawEvent) bool {
	for _, ev := range events {
		select {
		case b.out <- ev:
		case <-b.done:
			return false
		}
	}
	return true
}

func (b *inotifyBackend) process(buf []byte) bool {
	events := b.evBuf[:0]
	errs := b.errBuf[:0]
	b.mu.Lock()
	for off := 0; off+inotifyEventHdrSize <= len(buf); {
		wd := int32(binary.NativeEndian.Uint32(buf[off:])) //nolint:gosec // inotify watch descriptors fit in int32
		mask := binary.NativeEndian.Uint32(buf[off+inotifyUint32Size:])
		nameLen := binary.NativeEndian.Uint32(buf[off+inotifyEventHdrSize-inotifyUint32Size:])
		off += inotifyEventHdrSize
		if off+int(nameLen) > len(buf) {
			break
		}
		cp := bytes.IndexByte(buf[off:off+int(nameLen)], 0)
		var name string
		if cp >= 0 {
			name = string(buf[off : off+cp])
		} else {
			name = string(buf[off : off+int(nameLen)])
		}
		off += int(nameLen)
		if mask&unix.IN_Q_OVERFLOW != 0 {
			errs = append(errs, ErrOverflow)
			b.resyncLocked(&events, &errs)
			continue
		}
		if mask&unix.IN_IGNORED != 0 {
			if path, ok := b.wdToPath[wd]; ok {
				delete(b.wdToPath, wd)
				delete(b.pathToWd, path)
			}
			continue
		}
		dirPath, ok := b.wdToPath[wd]
		if !ok {
			continue
		}
		target := dirPath
		if name != "" {
			if strings.HasSuffix(dirPath, pathSeparator) {
				target = dirPath + name
			} else {
				target = dirPath + pathSeparator + name
			}
		}
		isDir := mask&unix.IN_ISDIR != 0
		switch {
		case mask&(unix.IN_CREATE|unix.IN_MOVED_TO) != 0:
			events = append(events, rawEvent{path: target, kind: Create, isDir: isDir})
			if isDir {
				prune := b.findPruneLocked(target)
				if err := b.addTreeLocked(target, prune, true, &events, &errs); err != nil {
					errs = append(errs, err)
				}
			}
		case mask&(unix.IN_DELETE|unix.IN_MOVED_FROM) != 0:
			events = append(events, rawEvent{path: target, kind: Delete, isDir: isDir})
			if isDir {
				b.removeTreeLocked(target)
			}
		case mask&unix.IN_MODIFY != 0:
			if !isDir {
				events = append(events, rawEvent{path: target, kind: Modify})
			}
		case mask&(unix.IN_DELETE_SELF|unix.IN_MOVE_SELF) != 0:
			delete(b.wdToPath, wd)
			delete(b.pathToWd, dirPath)
		}
	}
	b.mu.Unlock()
	b.evBuf = events
	b.errBuf = errs
	for _, err := range errs {
		b.reportError(err)
	}
	ok := b.emitAll(events)
	clear(events)
	clear(errs)
	b.evBuf = events[:0]
	b.errBuf = errs[:0]
	return ok
}

func (b *inotifyBackend) watch(root string, prune pruneFunc) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	b.roots[root] = prune
	var errs []error
	if err := b.addTreeLocked(root, prune, false, nil, &errs); err != nil {
		b.removeTreeLocked(root)
		delete(b.roots, root)
		return err
	}
	for _, err := range errs {
		b.reportError(err)
	}
	return nil
}

func (b *inotifyBackend) refresh(root string, prune pruneFunc) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	b.roots[root] = prune
	var errs []error
	if err := b.addTreeLocked(root, prune, false, nil, &errs); err != nil {
		return err
	}
	for _, err := range errs {
		b.reportError(err)
	}
	return nil
}

func (b *inotifyBackend) unwatch(root string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.roots, root)
	b.removeTreeLocked(root)
	return nil
}

func (b *inotifyBackend) resyncLocked(events *[]rawEvent, errs *[]error) {
	roots := make([]string, 0, len(b.roots))
	for root := range b.roots {
		roots = append(roots, root)
	}
	for _, root := range roots {
		prune := b.roots[root]
		if err := b.addTreeLocked(root, prune, false, events, errs); err != nil && !errors.Is(err, fs.ErrNotExist) {
			*errs = append(*errs, err)
		}
	}
}

func (b *inotifyBackend) findPruneLocked(target string) pruneFunc {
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

func (b *inotifyBackend) addTreeLocked(root string, prune pruneFunc, emit bool, events *[]rawEvent, errs *[]error) error {
	emitEvent := func(ev rawEvent) {
		if events != nil {
			*events = append(*events, ev)
		}
	}
	report := func(err error) {
		if errs != nil {
			*errs = append(*errs, err)
		}
	}
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if path == root {
				return walkErr
			}
			report(fmt.Errorf("walk %q: %w", path, walkErr))
			if d != nil && d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.IsDir() {
			if emit && path != root {
				emitEvent(rawEvent{path: path, kind: Create})
			}
			return nil
		}
		if prune != nil && prune(path) {
			return filepath.SkipDir
		}
		if _, exists := b.pathToWd[path]; !exists {
			wd, err := unix.InotifyAddWatch(b.fd, path, inotifyWatchMask)
			if err != nil {
				switch {
				case errors.Is(err, unix.ENOENT):
					if path == root {
						return err
					}
					return nil
				case errors.Is(err, unix.EACCES), errors.Is(err, unix.EPERM):
					report(fmt.Errorf(errInotifyAddWatch, path, err))
					if path == root {
						return err
					}
					return filepath.SkipDir
				default:
					return fmt.Errorf(errInotifyAddWatch, path, err)
				}
			} else {
				b.wdToPath[int32(wd)] = path //nolint:gosec // inotify watch descriptors fit in int32
				b.pathToWd[path] = int32(wd) //nolint:gosec // inotify watch descriptors fit in int32
			}
		}
		if emit && path != root {
			emitEvent(rawEvent{path: path, kind: Create, isDir: true})
		}
		return nil
	})
}

func (b *inotifyBackend) removeTreeLocked(root string) {
	var paths []string
	for path := range b.pathToWd {
		if isPathUnder(root, path) {
			paths = append(paths, path)
		}
	}
	for _, path := range paths {
		wd, ok := b.pathToWd[path]
		if !ok {
			continue
		}
		_, _ = unix.InotifyRmWatch(b.fd, uint32(wd)) //nolint:gosec // inotify watch descriptors fit in uint32
		delete(b.pathToWd, path)
		delete(b.wdToPath, wd)
	}
}
