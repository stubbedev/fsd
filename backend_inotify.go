//go:build linux && !fsd_poll

package fsd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

const exactFlush = true

const backendName = "inotify"

const nestRoots = false

const (
	inotifyInitFlags     = unix.IN_CLOEXEC | unix.IN_NONBLOCK
	inotifyDirOpenFlags  = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC
	inotifyDirMask       = unix.IN_CREATE | unix.IN_DELETE | unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_DELETE_SELF | unix.IN_MOVE_SELF | unix.IN_ONLYDIR | unix.IN_EXCL_UNLINK
	inotifyEventHdrSize  = 16
	inotifyUint32Size    = 4
	inotifyEventMaxSize  = inotifyEventHdrSize + unix.NAME_MAX + 1
	inotifyReadBufSize   = 64 * 1024
	inotifyPathBufSize   = 256
	inotifyFileName      = "inotify"
	direntBufSize        = 32 * 1024
	direntReclenOffset   = 16
	direntTypeOffset     = 18
	direntNameOffset     = 19
	errInotifyAddWatch   = "inotify add watch %q: %w"
	errInotifyRead       = "read inotify fd: %w"
	errInotifyQueued     = "size of the inotify queue: %w"
	errInotifyCreateBase = "create inotify instance: %w"
	errOpenDir           = "open directory %q: %w"
	errReadDir           = "read directory %q: %w"
	errStatEntry         = "stat %q: %w"
)

var inotifyKindBits = kindBits{
	Modify:       unix.IN_MODIFY,
	Attrib:       unix.IN_ATTRIB,
	Open:         unix.IN_OPEN,
	CloseWrite:   unix.IN_CLOSE_WRITE,
	CloseNoWrite: unix.IN_CLOSE_NOWRITE,
}

var supportedKinds = inotifyKindBits.reported() | renameKinds

type inotifyBackend struct {
	sink
	fd        int
	file      *os.File
	conn      syscall.RawConn
	closeOnce sync.Once
	wg        sync.WaitGroup

	readMu   sync.Mutex
	readBuf  []byte
	loopErr  error
	flushErr error
	readOnce func(fd uintptr) bool
	drain    func(fd uintptr)

	hints      kernelHints
	fileMask   uint32
	mu         sync.Mutex
	wdToPath   map[int32]inotifyTarget
	aliases    map[int32][]inotifyTarget
	pathToWd   map[string]inotifyWatch
	gen        uint64
	roots      rootSet
	closed     bool
	pathBuf    []byte
	direntBuf  []byte
	dirStack   []string
	loopBatch  batch
	taken      uint64
	found      foundEntries
	adoptFile  func(dir string, name []byte)
	adoptDir   func(path string)
	ignoreFile func(dir string, name []byte)
	ignoreDir  func(path string)
}

type inotifyWatch struct {
	wd   int32
	gen  uint64
	mask uint32
	file bool
}

type inotifyTarget struct {
	path  string
	file  bool
	since uint64
}

func (t inotifyTarget) samePath(other inotifyTarget) bool { return t.path == other.path }

type treeWalk struct {
	prune  pruneFunc
	bt     *batch
	onFile func(dir string, name []byte)
	onDir  func(path string)
}

func newBackend(hints kernelHints) (backend, error) {
	fd, err := unix.InotifyInit1(inotifyInitFlags)
	if err != nil {
		return nil, fmt.Errorf(errInotifyCreateBase, err)
	}
	file := os.NewFile(uintptr(fd), inotifyFileName)
	conn, err := file.SyscallConn()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf(errInotifyCreateBase, err)
	}
	b := &inotifyBackend{
		sink:       newSink(),
		hints:      hints,
		fileMask:   inotifyKindBits.mask(hints.kinds()),
		fd:         fd,
		file:       file,
		conn:       conn,
		readBuf:    make([]byte, inotifyReadBufSize),
		wdToPath:   make(map[int32]inotifyTarget),
		aliases:    make(map[int32][]inotifyTarget),
		pathToWd:   make(map[string]inotifyWatch),
		roots:      make(rootSet),
		pathBuf:    make([]byte, 0, inotifyPathBufSize),
		direntBuf:  make([]byte, direntBufSize),
		ignoreFile: func(string, []byte) {},
		ignoreDir:  func(string) {},
		loopBatch:  batch{accepts: hints.accepts},
		found:      newFoundEntries(),
	}
	b.adoptFile = func(dir string, name []byte) {
		if path := b.joinViewLocked(dir, name); hints.accepts(Create, path) {
			b.found.hold(strings.Clone(path), false)
		}
	}
	b.adoptDir = func(path string) { b.found.hold(path, true) }
	b.readOnce = b.readAvailable
	b.drain = b.drainAvailable
	if !hints.flushOnly() {
		b.wg.Go(b.loop)
	}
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
	if err := b.conn.Read(b.readOnce); err != nil {
		select {
		case <-b.done:
		default:
			b.reportError(fmt.Errorf(errInotifyRead, err))
		}
		return
	}
	if !errors.Is(b.loopErr, ErrClosed) {
		b.reportError(b.loopErr)
	}
}

func (b *inotifyBackend) readAvailable(fd uintptr) bool {
	b.readMu.Lock()
	defer b.readMu.Unlock()
	b.loopErr = b.readUntilEmptyLocked(fd)
	return b.loopErr != nil
}

func (b *inotifyBackend) readUntilEmptyLocked(fd uintptr) error {
	for {
		n, err := b.readLocked(fd)
		if errors.Is(err, unix.EAGAIN) {
			return nil
		}
		if err != nil {
			return err
		}
		if !b.process(b.readBuf[:n]) {
			return ErrClosed
		}
		if len(b.readBuf)-n >= inotifyEventMaxSize && !b.found.pending() {
			return nil
		}
	}
}

func (b *inotifyBackend) readLocked(fd uintptr) (int, error) {
	for {
		n, err := b.takeQueued(int(fd))
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil && !errors.Is(err, unix.EAGAIN) {
			return 0, fmt.Errorf(errInotifyRead, err)
		}
		return n, err
	}
}

func (b *inotifyBackend) takeQueued(fd int) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, err := unix.Read(fd, b.readBuf)
	if err == nil {
		b.taken += uint64(n) //nolint:gosec // a successful read returns a non-negative count
	}
	return n, err
}

func (b *inotifyBackend) flush() error {
	b.readMu.Lock()
	defer b.readMu.Unlock()
	b.flushErr = nil
	if err := b.conn.Control(b.drain); err != nil {
		return ErrClosed
	}
	return b.flushErr
}

func (b *inotifyBackend) drainAvailable(fd uintptr) {
	b.flushErr = b.readUntilEmptyLocked(fd)
}

func (b *inotifyBackend) process(buf []byte) bool {
	bt := &b.loopBatch
	b.mu.Lock()
	start := b.taken - uint64(len(buf))
	for off := 0; off+inotifyEventHdrSize <= len(buf); {
		pos := start + uint64(off)
		b.found.release(pos, bt)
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
			b.found.release(math.MaxUint64, bt)
			b.rearmLocked(bt)
			continue
		}
		watched, ok := b.wdToPath[wd]
		if !ok {
			continue
		}
		aliases := slices.Clone(b.aliases[wd])
		if mask&unix.IN_IGNORED != 0 {
			b.unbindLocked(watched.path, wd)
			b.loseRootLocked(watched.path)
			for _, alias := range aliases {
				b.unbindLocked(alias.path, wd)
				b.loseRootLocked(alias.path)
			}
			continue
		}
		if watched.since <= pos {
			b.handleLocked(watched, wd, mask, name)
		}
		for _, alias := range aliases {
			if alias.since <= pos {
				b.handleLocked(alias, wd, mask, name)
			}
		}
	}
	b.found.release(b.taken, bt)
	b.mu.Unlock()
	return b.deliver(bt)
}

func (b *inotifyBackend) handleLocked(watched inotifyTarget, wd int32, mask uint32, name []byte) {
	bt := &b.loopBatch
	dirPath := watched.path
	b.found.reveal(dirPath, bt)
	if watched.file {
		bt.addKinds(dirPath, inotifyKindBits.kinds(mask), false)
		return
	}
	isDir := mask&unix.IN_ISDIR != 0
	switch {
	case mask&(unix.IN_CREATE|unix.IN_MOVED_TO) != 0:
		target := b.joinViewLocked(dirPath, name)
		arrived := Create
		if mask&unix.IN_MOVED_TO != 0 {
			arrived = MoveIn
		}
		found := b.found.claim(target, bt)
		bt.addBorrowed(target, arrived, isDir)
		switch {
		case isDir:
			if bound := b.keepsWatchLocked(target); !found || !bound {
				b.adoptTreeLocked(strings.Clone(target))
			}
		case b.pathToWd[dirPath].mask&b.fileMask == 0 && b.hints.watchesFile(target):
			target = strings.Clone(target)
			if w, stale := b.pathToWd[target]; stale && w.file {
				b.rmWatchLocked(target, w.wd)
			}
			if err := b.addFileWatchLocked(target); err != nil {
				bt.fail(err)
			}
		}
	case mask&unix.IN_DELETE != 0:
		target := b.joinViewLocked(dirPath, name)
		b.found.reveal(target, bt)
		bt.addBorrowed(target, Delete, isDir)
		if !isDir {
			return
		}
		b.found.depart(target)
		if w, watched := b.pathToWd[target]; watched {
			b.unbindLocked(target, w.wd)
		}
	case mask&unix.IN_MOVED_FROM != 0:
		target := b.joinViewLocked(dirPath, name)
		b.found.reveal(target, bt)
		bt.addBorrowed(target, MoveOut, isDir)
		if isDir {
			b.removeTreeLocked(target)
		}
	case mask&unix.IN_MOVE_SELF != 0:
		if !b.stillAtLocked(dirPath, wd) {
			b.removeTreeLocked(dirPath)
		}
	case len(name) > 0:
		if kinds := inotifyKindBits.kinds(mask).reportable(isDir); kinds != 0 {
			target := b.joinViewLocked(dirPath, name)
			b.found.reveal(target, bt)
			bt.addKindsBorrowed(target, kinds, isDir)
		}
	}
}

func (b *inotifyBackend) keepsWatchLocked(dir string) bool {
	w, bound := b.pathToWd[dir]
	if !bound || b.stillAtLocked(dir, w.wd) {
		return bound
	}
	b.rmWatchLocked(dir, w.wd)
	return false
}

func (b *inotifyBackend) stillAtLocked(path string, wd int32) bool {
	found, err := unix.InotifyAddWatch(b.fd, path, inotifyDirMask|unix.IN_MASK_ADD)
	if err != nil {
		return false
	}
	if int32(found) == wd { //nolint:gosec // inotify watch descriptors fit in int32
		return true
	}
	if _, bound := b.wdToPath[int32(found)]; !bound { //nolint:gosec // inotify watch descriptors fit in int32
		_, _ = unix.InotifyRmWatch(b.fd, uint32(found)) //nolint:gosec // inotify watch descriptors fit in uint32
	}
	return false
}

func (b *inotifyBackend) adoptTreeLocked(dir string) {
	prune, ok := b.roots.pruneFor(dir)
	if !ok {
		return
	}
	bt := &b.loopBatch
	b.found.depart(dir)
	if err := b.walkLocked(dir, treeWalk{prune: prune, bt: bt, onFile: b.adoptFile, onDir: b.adoptDir}); err != nil && !errors.Is(err, unix.ENOENT) {
		bt.fail(err)
	}
	if !b.found.pending() {
		return
	}
	end, err := b.queueEndLocked()
	if err != nil {
		bt.fail(err)
	}
	b.found.seal(end)
}

func (b *inotifyBackend) queueEndLocked() (uint64, error) {
	queued, err := unix.IoctlGetUint32(b.fd, unix.TIOCINQ)
	if err != nil {
		return b.taken, fmt.Errorf(errInotifyQueued, err)
	}
	return b.taken + uint64(queued), nil
}

func (b *inotifyBackend) watch(roots []watchRoot, prune pruneFunc) error {
	return watchEach(roots, func(root watchRoot) error { return b.watchRoot(root, prune) })
}

func (b *inotifyBackend) watchRoot(root watchRoot, prune pruneFunc) error {
	var bt batch
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	err := b.syncRootLocked(root.path, rootEntry{prune: prune, subtree: root.subtree}, &bt)
	b.mu.Unlock()
	b.deliver(&bt)
	return err
}

func (b *inotifyBackend) extend(root watchRoot, prune pruneFunc, regions []watchRegion) error {
	var bt batch
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	entry := rootEntry{prune: prune, subtree: root.subtree}
	if _, ok := b.roots[root.path]; !ok {
		err := b.syncRootLocked(root.path, entry, &bt)
		b.mu.Unlock()
		b.deliver(&bt)
		return err
	}
	b.roots[root.path] = entry
	var err error
	for _, region := range regions {
		if err = b.extendLocked(root.path, region, entry, &bt); err != nil {
			break
		}
	}
	b.mu.Unlock()
	b.deliver(&bt)
	return err
}

func (b *inotifyBackend) extendLocked(root string, region watchRegion, entry rootEntry, bt *batch) error {
	if region.kind == regionFile {
		if parent, watched := b.pathToWd[region.dir()]; watched {
			if b.fileMask == 0 || parent.mask&b.fileMask != 0 {
				return nil
			}
			return ignoreGone(b.addFileWatchLocked(region.path))
		}
		region = watchRegion{path: region.dir(), kind: regionDir}
	}
	if _, watched := b.pathToWd[region.path]; !watched && region.path != root {
		var chain []string
		for dir := filepath.Dir(region.path); dir != root; dir = filepath.Dir(dir) {
			if _, ok := b.pathToWd[dir]; ok {
				break
			}
			chain = append(chain, dir)
		}
		for _, dir := range slices.Backward(chain) {
			if err := b.addWatchLocked(dir); err != nil {
				return ignoreGone(err)
			}
		}
	}
	if region.kind == regionDir {
		return ignoreGone(b.ensureWatchLocked(region.path))
	}
	return ignoreGone(b.walkLocked(region.path, treeWalk{prune: entry.prune, bt: bt, onFile: b.ignoreFile, onDir: b.ignoreDir}))
}

func gone(err error) bool {
	return errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR)
}

func ignoreGone(err error) error {
	if gone(err) {
		return nil
	}
	return err
}

func (b *inotifyBackend) unwatch(roots []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, root := range roots {
		b.releaseRootLocked(root)
		delete(b.roots, root)
	}
}

func (b *inotifyBackend) syncRootLocked(root string, entry rootEntry, bt *batch) error {
	b.gen++
	_, existed := b.roots[root]
	var err error
	if entry.subtree {
		err = b.walkLocked(root, treeWalk{prune: entry.prune, bt: bt, onFile: b.ignoreFile, onDir: b.ignoreDir})
	} else {
		err = b.addWatchLocked(root)
	}
	if err != nil {
		if !existed {
			b.releaseRootLocked(root)
		}
		return err
	}
	b.roots[root] = entry
	if existed {
		b.sweepLocked(root)
	}
	return nil
}

func (b *inotifyBackend) rearmLocked(bt *batch) {
	before := b.wdToPath
	b.wdToPath = make(map[int32]inotifyTarget, len(before))
	b.pathToWd = make(map[string]inotifyWatch, len(b.pathToWd))
	clear(b.aliases)
	for root, entry := range b.roots {
		if err := b.syncRootLocked(root, entry, bt); gone(err) {
			b.loseRootLocked(root)
		} else if err != nil {
			bt.fail(err)
		}
	}
	for wd := range before {
		if _, kept := b.wdToPath[wd]; !kept {
			_, _ = unix.InotifyRmWatch(b.fd, uint32(wd)) //nolint:gosec // inotify watch descriptors fit in uint32
		}
	}
}

func (bt *batch) addBorrowed(path string, kind EventKind, isDir bool) {
	if bt.accepts(kind, path) {
		bt.events = append(bt.events, rawEvent{path: strings.Clone(path), kind: kind, isDir: isDir})
	}
}

func (bt *batch) addKindsBorrowed(path string, kinds kindSet, isDir bool) {
	for k := range kinds.reportable(isDir).each {
		bt.addBorrowed(path, k, isDir)
	}
}

func (b *inotifyBackend) joinPathLocked(dir string, name []byte) string {
	return strings.Clone(b.joinViewLocked(dir, name))
}

func (b *inotifyBackend) joinViewLocked(dir string, name []byte) string {
	b.pathBuf = append(b.pathBuf[:0], dir...)
	if dir[len(dir)-1] != pathSep {
		b.pathBuf = append(b.pathBuf, pathSep)
	}
	b.pathBuf = append(b.pathBuf, name...)
	return unsafe.String(unsafe.SliceData(b.pathBuf), len(b.pathBuf)) //nolint:gosec // the view is only read before pathBuf is next written
}

func (b *inotifyBackend) dirMask(dir string) uint32 {
	if b.hints.watchesChildren(dir) {
		return inotifyDirMask | b.fileMask
	}
	return inotifyDirMask
}

func (b *inotifyBackend) ensureWatchLocked(dir string) error {
	if w, ok := b.pathToWd[dir]; ok && !w.file && w.mask == b.dirMask(dir) {
		return nil
	}
	return b.addWatchLocked(dir)
}

func (b *inotifyBackend) addWatchLocked(dir string) error {
	mask := b.dirMask(dir)
	w, exists := b.pathToWd[dir]
	if !exists || w.file || w.mask != mask {
		if err := b.bindLocked(inotifyTarget{path: dir}, mask); err != nil {
			return err
		}
	} else {
		w.gen = b.gen
		b.pathToWd[dir] = w
	}
	var err error
	b.hints.eachLiteralFile(dir, func(name string) {
		path := joinPath(dir, name)
		if mask&b.fileMask != 0 {
			if fw, ok := b.pathToWd[path]; ok && fw.file {
				b.rmWatchLocked(path, fw.wd)
			}
			return
		}
		if ferr := b.addFileWatchLocked(path); ferr != nil && err == nil {
			err = ferr
		}
	})
	return err
}

func (b *inotifyBackend) addFileWatchLocked(path string) error {
	if w, exists := b.pathToWd[path]; exists {
		if w.file {
			w.gen = b.gen
			b.pathToWd[path] = w
		}
		return nil
	}
	var st unix.Stat_t
	if err := unix.Stat(path, &st); gone(err) {
		return nil
	} else if err != nil {
		return fmt.Errorf(errStatEntry, path, err)
	}
	if st.Mode&unix.S_IFMT == unix.S_IFDIR {
		return nil
	}
	return ignoreGone(b.bindLocked(inotifyTarget{path: path, file: true}, b.fileMask))
}

func (b *inotifyBackend) bindLocked(target inotifyTarget, mask uint32) error {
	added, err := unix.InotifyAddWatch(b.fd, target.path, mask)
	if gone(err) {
		return err
	}
	if err != nil {
		return fmt.Errorf(errInotifyAddWatch, target.path, err)
	}
	wd := int32(added) //nolint:gosec // inotify watch descriptors fit in int32
	if old, bound := b.pathToWd[target.path]; bound && old.wd != wd {
		b.rmWatchLocked(target.path, old.wd)
	}
	b.pathToWd[target.path] = inotifyWatch{wd: wd, gen: b.gen, mask: mask, file: target.file}
	held, shared := b.wdToPath[wd]
	if !shared {
		b.wdToPath[wd] = target
		return nil
	}
	if !held.samePath(target) && !slices.ContainsFunc(b.aliases[wd], target.samePath) {
		if target.since, err = b.queueEndLocked(); err != nil {
			return err
		}
		b.aliases[wd] = append(b.aliases[wd], target)
	}
	wanted := b.pathToWd[held.path].mask
	for _, alias := range b.aliases[wd] {
		wanted |= b.pathToWd[alias.path].mask
	}
	if wanted == mask {
		return nil
	}
	if _, err := unix.InotifyAddWatch(b.fd, target.path, wanted); err != nil {
		return fmt.Errorf(errInotifyAddWatch, target.path, err)
	}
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
			child := b.joinViewLocked(dir, name)
			pruned := tw.prune(child)
			child = strings.Clone(child)
			if pruned {
				tw.onDir(child)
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

func (b *inotifyBackend) unbindLocked(path string, wd int32) (last bool) {
	if w, ok := b.pathToWd[path]; ok && w.wd == wd {
		delete(b.pathToWd, path)
	}
	aliases := b.aliases[wd]
	if held := b.wdToPath[wd]; held.path == path {
		if len(aliases) == 0 {
			delete(b.wdToPath, wd)
			return true
		}
		b.wdToPath[wd] = aliases[0]
		path = aliases[0].path
	}
	if len(aliases) == 0 {
		return false
	}
	if aliases = slices.DeleteFunc(aliases, inotifyTarget{path: path}.samePath); len(aliases) == 0 {
		delete(b.aliases, wd)
	} else {
		b.aliases[wd] = aliases
	}
	return false
}

func (b *inotifyBackend) removeTreeLocked(dir string) {
	b.found.depart(dir)
	for path, w := range b.pathToWd {
		if isPathUnder(dir, path) {
			b.rmWatchLocked(path, w.wd)
		}
	}
	for root := range b.roots {
		if isPathUnder(dir, root) {
			b.loseRootLocked(root)
		}
	}
}

func (b *inotifyBackend) loseRootLocked(path string) {
	if _, ok := b.roots[path]; ok {
		b.found.depart(path)
		delete(b.roots, path)
		b.loopBatch.addRootDeletion(path, scopeRootLost)
	}
}

func (b *inotifyBackend) releaseRootLocked(root string) {
	for path, w := range b.pathToWd {
		if isPathUnder(root, path) && !b.roots.ownedElsewhere(path, root) {
			b.rmWatchLocked(path, w.wd)
		}
	}
}

func (b *inotifyBackend) sweepLocked(root string) {
	for path, w := range b.pathToWd {
		if w.gen != b.gen && isPathUnder(root, path) && !b.roots.ownedElsewhere(path, root) {
			b.rmWatchLocked(path, w.wd)
		}
	}
}

func (b *inotifyBackend) rmWatchLocked(path string, wd int32) {
	if b.unbindLocked(path, wd) {
		_, _ = unix.InotifyRmWatch(b.fd, uint32(wd)) //nolint:gosec // inotify watch descriptors fit in uint32
	}
}
