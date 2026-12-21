//go:build linux && !fsd_poll

package fsd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	inotifyInitFlags     = unix.IN_CLOEXEC | unix.IN_NONBLOCK
	inotifyDirOpenFlags  = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC
	inotifyWatchMask     = unix.IN_MODIFY | unix.IN_CREATE | unix.IN_DELETE | unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_DELETE_SELF | unix.IN_MOVE_SELF | unix.IN_ONLYDIR | unix.IN_EXCL_UNLINK
	inotifyEventHdrSize  = 16
	inotifyUint32Size    = 4
	inotifyReadBufSize   = 64 * 1024
	inotifyPathBufSize   = 256
	inotifyFileName      = "inotify"
	direntBufSize        = 32 * 1024
	direntReclenOffset   = 16
	direntTypeOffset     = 18
	direntNameOffset     = 19
	errInotifyAddWatch   = "inotify add watch %q: %w"
	errInotifyRead       = "read inotify fd: %w"
	errInotifyCreateBase = "create inotify instance: %w"
	errOpenDir           = "open directory %q: %w"
	errReadDir           = "read directory %q: %w"
	errStatEntry         = "stat %q: %w"
)

type inotifyBackend struct {
	sink
	fd        int
	file      *os.File
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu         sync.Mutex
	wdToPath   map[int32]string
	pathToWd   map[string]inotifyWatch
	gen        uint64
	roots      rootSet
	closed     bool
	pathBuf    []byte
	direntBuf  []byte
	dirStack   []string
	loopBatch  batch
	adoptFile  func(dir string, name []byte)
	adoptDir   func(path string)
	ignoreFile func(dir string, name []byte)
	ignoreDir  func(path string)
}

type inotifyWatch struct {
	wd  int32
	gen uint64
}

type treeWalk struct {
	prune  pruneFunc
	bt     *batch
	onFile func(dir string, name []byte)
	onDir  func(path string)
}

func newBackend() (backend, error) {
	fd, err := unix.InotifyInit1(inotifyInitFlags)
	if err != nil {
		return nil, fmt.Errorf(errInotifyCreateBase, err)
	}
	b := &inotifyBackend{
		sink:       newSink(),
		fd:         fd,
		file:       os.NewFile(uintptr(fd), inotifyFileName),
		wdToPath:   make(map[int32]string),
		pathToWd:   make(map[string]inotifyWatch),
		roots:      make(rootSet),
		pathBuf:    make([]byte, 0, inotifyPathBufSize),
		direntBuf:  make([]byte, direntBufSize),
		ignoreFile: func(string, []byte) {},
		ignoreDir:  func(string) {},
	}
	b.adoptFile = func(dir string, name []byte) { b.loopBatch.add(b.joinPathLocked(dir, name), Create, false) }
	b.adoptDir = func(path string) { b.loopBatch.add(path, Create, true) }
	b.wg.Go(b.loop)
	return b, nil
}

func (b *inotifyBackend) close() error {
	b.closeOnce.Do(func() {
		close(b.done)
		b.mu.Lock()
		b.closed = true
		b.mu.Unlock()
		_ = b.file.Close()
		b.wg.Wait()
	})
	return nil
}

func (b *inotifyBackend) loop() {
	defer close(b.out)
	defer close(b.errs)
	buf := make([]byte, inotifyReadBufSize)
	for {
		n, err := b.file.Read(buf)
		if err != nil {
			if !errors.Is(err, os.ErrClosed) {
				b.reportError(fmt.Errorf(errInotifyRead, err))
			}
			return
		}
		if !b.process(buf[:n]) {
			return
		}
	}
}

func (b *inotifyBackend) process(buf []byte) bool {
	bt := &b.loopBatch
	b.mu.Lock()
	for off := 0; off+inotifyEventHdrSize <= len(buf); {
		wd := int32(binary.NativeEndian.Uint32(buf[off:])) //nolint:gosec // inotify watch descriptors fit in int32
		mask := binary.NativeEndian.Uint32(buf[off+inotifyUint32Size:])
		nameLen := int(binary.NativeEndian.Uint32(buf[off+inotifyEventHdrSize-inotifyUint32Size:]))
		off += inotifyEventHdrSize
		if off+nameLen > len(buf) {
			break
		}
		name := buf[off : off+nameLen]
		if i := bytes.IndexByte(name, 0); i >= 0 {
			name = name[:i]
		}
		off += nameLen
		if mask&unix.IN_Q_OVERFLOW != 0 {
			bt.fail(ErrOverflow)
			b.resyncLocked(bt)
			continue
		}
		dirPath, ok := b.wdToPath[wd]
		if !ok {
			continue
		}
		isDir := mask&unix.IN_ISDIR != 0
		switch {
		case mask&unix.IN_IGNORED != 0:
			b.forgetLocked(dirPath, wd)
		case mask&(unix.IN_CREATE|unix.IN_MOVED_TO) != 0:
			target := b.joinPathLocked(dirPath, name)
			bt.add(target, Create, isDir)
			if isDir {
				b.adoptTreeLocked(target)
			}
		case mask&unix.IN_DELETE != 0:
			target := b.joinPathLocked(dirPath, name)
			bt.add(target, Delete, isDir)
			if w, watched := b.pathToWd[target]; isDir && watched {
				b.forgetLocked(target, w.wd)
			}
		case mask&unix.IN_MOVED_FROM != 0:
			target := b.joinPathLocked(dirPath, name)
			bt.add(target, Delete, isDir)
			if isDir {
				b.removeTreeLocked(target)
			}
		case mask&unix.IN_MODIFY != 0:
			if !isDir {
				bt.add(b.joinPathLocked(dirPath, name), Modify, false)
			}
		case mask&unix.IN_MOVE_SELF != 0:
			b.removeTreeLocked(dirPath)
		}
	}
	b.mu.Unlock()
	return b.deliver(bt)
}

func (b *inotifyBackend) adoptTreeLocked(dir string) {
	prune, ok := b.roots.pruneFor(dir)
	if !ok {
		return
	}
	bt := &b.loopBatch
	if err := b.walkLocked(dir, treeWalk{prune: prune, bt: bt, onFile: b.adoptFile, onDir: b.adoptDir}); err != nil && !errors.Is(err, unix.ENOENT) {
		bt.fail(err)
	}
}

func (b *inotifyBackend) watch(root string, prune pruneFunc) error {
	var bt batch
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	err := b.syncRootLocked(root, prune, &bt)
	b.mu.Unlock()
	b.deliver(&bt)
	return err
}

func (b *inotifyBackend) watchAdded(root string, prune pruneFunc, additions []string) error {
	var bt batch
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	if _, ok := b.roots[root]; !ok {
		err := b.syncRootLocked(root, prune, &bt)
		b.mu.Unlock()
		b.deliver(&bt)
		return err
	}
	b.roots[root] = prune
	var err error
	for _, target := range additions {
		if !relUnderPrefix(root, target) {
			continue
		}
		if werr := b.addAddedLocked(root, target, prune, &bt); werr != nil && !errors.Is(werr, unix.ENOENT) {
			err = werr
			break
		}
	}
	b.mu.Unlock()
	b.deliver(&bt)
	return err
}

func (b *inotifyBackend) addAddedLocked(root, target string, prune pruneFunc, bt *batch) error {
	if !samePath(root, target) {
		var chain []string
		for cur := filepath.Dir(target); ; cur = filepath.Dir(cur) {
			if _, ok := b.pathToWd[cur]; ok || samePath(cur, root) {
				break
			}
			chain = append(chain, cur)
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
		}
		for _, dir := range slices.Backward(chain) {
			if err := b.addWatchLocked(dir); err != nil {
				if errors.Is(err, unix.ENOENT) {
					return nil
				}
				return err
			}
		}
	}
	return b.walkLocked(target, treeWalk{prune: prune, bt: bt, onFile: b.ignoreFile, onDir: b.ignoreDir})
}

func (b *inotifyBackend) unwatch(root string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.roots, root)
	b.removeTreeLocked(root)
}

func (b *inotifyBackend) syncRootLocked(root string, prune pruneFunc, bt *batch) error {
	b.gen++
	if err := b.walkLocked(root, treeWalk{prune: prune, bt: bt, onFile: b.ignoreFile, onDir: b.ignoreDir}); err != nil {
		if _, existed := b.roots[root]; !existed {
			b.removeTreeLocked(root)
		}
		return err
	}
	b.roots[root] = prune
	b.sweepLocked(root)
	return nil
}

func (b *inotifyBackend) resyncLocked(bt *batch) {
	for root, prune := range b.roots {
		if err := b.syncRootLocked(root, prune, bt); err != nil && !errors.Is(err, unix.ENOENT) {
			bt.fail(err)
		}
	}
}

func (b *inotifyBackend) joinPathLocked(dir string, name []byte) string {
	b.pathBuf = append(b.pathBuf[:0], dir...)
	if dir[len(dir)-1] != pathSep {
		b.pathBuf = append(b.pathBuf, pathSep)
	}
	b.pathBuf = append(b.pathBuf, name...)
	return string(b.pathBuf)
}

func (b *inotifyBackend) addWatchLocked(dir string) error {
	if w, exists := b.pathToWd[dir]; exists {
		w.gen = b.gen
		b.pathToWd[dir] = w
		return nil
	}
	wd, err := unix.InotifyAddWatch(b.fd, dir, inotifyWatchMask)
	if err != nil {
		return fmt.Errorf(errInotifyAddWatch, dir, err)
	}
	b.wdToPath[int32(wd)] = dir                               //nolint:gosec // inotify watch descriptors fit in int32
	b.pathToWd[dir] = inotifyWatch{wd: int32(wd), gen: b.gen} //nolint:gosec // inotify watch descriptors fit in int32
	return nil
}

func (b *inotifyBackend) walkLocked(root string, tw treeWalk) error {
	if tw.prune(root) {
		return nil
	}
	if err := b.addWatchLocked(root); err != nil {
		return err
	}
	stack, err := b.readDirLocked(root, tw, b.dirStack[:0])
	if err != nil {
		return err
	}
	for len(stack) > 0 {
		dir := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		stack, err = b.readDirLocked(dir, tw, stack)
		if err != nil && !errors.Is(err, unix.ENOENT) {
			tw.bt.fail(err)
		}
	}
	b.dirStack = stack[:0]
	return nil
}

func (b *inotifyBackend) readDirLocked(dir string, tw treeWalk, stack []string) ([]string, error) {
	fd, err := unix.Open(dir, inotifyDirOpenFlags, 0)
	if err != nil {
		return stack, fmt.Errorf(errOpenDir, dir, err)
	}
	defer func() { _ = unix.Close(fd) }()
	buf := b.direntBuf
	for {
		n, err := unix.Getdents(fd, buf)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return stack, fmt.Errorf(errReadDir, dir, err)
		}
		if n == 0 {
			return stack, nil
		}
		for off := 0; off < n; {
			reclen := int(binary.NativeEndian.Uint16(buf[off+direntReclenOffset:]))
			typ := buf[off+direntTypeOffset]
			name := buf[off+direntNameOffset : off+reclen]
			off += reclen
			if i := bytes.IndexByte(name, 0); i >= 0 {
				name = name[:i]
			}
			if isDotEntry(name) {
				continue
			}
			isDir := typ == unix.DT_DIR
			if typ == unix.DT_UNKNOWN {
				var st unix.Stat_t
				if err := unix.Fstatat(fd, string(name), &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
					if !errors.Is(err, unix.ENOENT) {
						tw.bt.fail(fmt.Errorf(errStatEntry, b.joinPathLocked(dir, name), err))
					}
					continue
				}
				isDir = st.Mode&unix.S_IFMT == unix.S_IFDIR
			}
			if !isDir {
				tw.onFile(dir, name)
				continue
			}
			child := b.joinPathLocked(dir, name)
			if tw.prune(child) {
				continue
			}
			if err := b.addWatchLocked(child); err != nil {
				if !errors.Is(err, unix.ENOENT) {
					tw.bt.fail(err)
				}
				continue
			}
			tw.onDir(child)
			stack = append(stack, child)
		}
	}
}

func isDotEntry(name []byte) bool {
	return string(name) == currentDirSeg || string(name) == parentDirSeg
}

func (b *inotifyBackend) forgetLocked(path string, wd int32) {
	if w, ok := b.pathToWd[path]; ok && w.wd == wd {
		delete(b.pathToWd, path)
	}
	if b.wdToPath[wd] == path {
		delete(b.wdToPath, wd)
	}
}

func (b *inotifyBackend) removeTreeLocked(root string) {
	for path, w := range b.pathToWd {
		if isPathUnder(root, path) {
			b.rmWatchLocked(path, w.wd)
		}
	}
}

func (b *inotifyBackend) sweepLocked(root string) {
	for path, w := range b.pathToWd {
		if w.gen != b.gen && isPathUnder(root, path) {
			b.rmWatchLocked(path, w.wd)
		}
	}
}

func (b *inotifyBackend) rmWatchLocked(path string, wd int32) {
	_, _ = unix.InotifyRmWatch(b.fd, uint32(wd)) //nolint:gosec // inotify watch descriptors fit in uint32
	delete(b.pathToWd, path)
	delete(b.wdToPath, wd)
}
