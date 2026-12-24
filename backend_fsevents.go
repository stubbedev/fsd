//go:build darwin && !fsd_poll

package fsd

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const exactFlush = false

const backendName = "FSEvents"

const nestRoots = false

const (
	fseventsFineFS         = "apfs"
	fseventsHistoryWindow  = 5 * time.Second
	fseventsBirthMemory    = time.Minute
	fseventsSinceNow       = ^uint64(0)
	fseventsFlagNoDefer    = 0x00000002
	fseventsFlagFileEvents = 0x00000010
	fseventsCreateFlags    = fseventsFlagNoDefer | fseventsFlagFileEvents
	fseventsMustScanSubs   = 0x00000001
	fseventsUserDropped    = 0x00000002
	fseventsKernelDropped  = 0x00000004
	fseventsItemCreated    = 0x00000100
	fseventsItemRemoved    = 0x00000200
	fseventsItemInodeMeta  = 0x00000400
	fseventsItemRenamed    = 0x00000800
	fseventsItemModified   = 0x00001000
	fseventsItemFinderInfo = 0x00002000
	fseventsItemOwner      = 0x00004000
	fseventsItemXattr      = 0x00008000
	fseventsItemIsDir      = 0x00020000
	fseventsDroppedMask    = fseventsMustScanSubs | fseventsUserDropped | fseventsKernelDropped
	fseventsMovedMask      = fseventsItemCreated | fseventsItemRemoved | fseventsItemRenamed
	fseventsAttribMask     = fseventsItemInodeMeta | fseventsItemFinderInfo | fseventsItemOwner | fseventsItemXattr
	fseventsWakeBufSize    = 1
	fseventsPipeName       = "fsevents"
	cfStringEncodingUTF8   = 0x08000100
	dispatchTimeForever    = ^uintptr(0)
	rtldNow                = 0x2
	cBooleanMask           = 0xff
	rtldDefault            = ^uintptr(1)
	nulTerminator          = "\x00"
	libCoreServices        = "/System/Library/Frameworks/CoreServices.framework/CoreServices"
	libCoreFoundation      = "/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation"
	fseventsQueueLabel     = "fsd" + nulTerminator
	errFSEventsOpenLib     = "fsd: load %s"
	errFSEventsSymbol      = "fsd: resolve %s"
	errFSEventsResolve     = "resolve watch root %q: %w"
	errFSEventsCreate      = "fsd: create FSEvents stream for %d roots"
	errFSEventsStart       = "fsd: start FSEvents stream for %d roots"
	errFSEventsPipe        = "create FSEvents wake pipe: %w"
	errFSEventsPath        = "fsd: watch root %q is not valid UTF-8"
	errFSEventsRead        = "read FSEvents wake pipe: %w"
)

//go:cgo_import_dynamic fsd_dlopen dlopen "/usr/lib/libSystem.B.dylib"
//go:cgo_import_dynamic fsd_dlsym dlsym "/usr/lib/libSystem.B.dylib"

//go:linkname libcCall syscall.syscall6
func libcCall(fn, a1, a2, a3, a4, a5, a6 uintptr) (r1, r2 uintptr, err syscall.Errno)

var fseventsKindBits = kindBits{
	Modify: fseventsItemModified,
	Attrib: fseventsAttribMask,
}

var supportedKinds = fseventsKindBits.reported() | renameKinds

var (
	dlopenAddr           uintptr
	dlsymAddr            uintptr
	fseventsCallbackAddr uintptr
	fseventsNoopAddr     uintptr
	fseventsCreateAddr   uintptr
)

var fseventsStreamCreateFn uintptr //nolint:unused // read by fsd_create_trampoline

type fseventsShared struct {
	write uintptr
	wait  uintptr
	fd    uintptr
	sem   uintptr
	n     uintptr
	paths unsafe.Pointer
	flags unsafe.Pointer
	ids   unsafe.Pointer
	wake  byte //nolint:unused // the byte fsd_callback writes to the pipe
}

type fseventsContext struct {
	version         uintptr
	info            *fseventsShared
	retain          uintptr
	release         uintptr
	copyDescription uintptr
}

type fseventsLib struct {
	cfStringCreate   uintptr
	cfArrayCreate    uintptr
	cfRelease        uintptr
	streamSetQueue   uintptr
	streamStart      uintptr
	streamStop       uintptr
	streamInvalidate uintptr
	streamRelease    uintptr
	streamLatestID   uintptr
	streamFlushSync  uintptr
	currentEventID   uintptr
	queueCreate      uintptr
	objectRelease    uintptr
	syncF            uintptr
	semCreate        uintptr
	semSignal        uintptr
	semWait          uintptr
	write            uintptr
}

var loadFSEvents = sync.OnceValues(func() (*fseventsLib, error) {
	coreServices, err := dlopen(libCoreServices)
	if err != nil {
		return nil, err
	}
	coreFoundation, err := dlopen(libCoreFoundation)
	if err != nil {
		return nil, err
	}
	var createFn uintptr
	lib := &fseventsLib{}
	for _, sym := range []struct {
		handle uintptr
		name   string
		dst    *uintptr
	}{
		{coreFoundation, "CFStringCreateWithCString", &lib.cfStringCreate},
		{coreFoundation, "CFArrayCreate", &lib.cfArrayCreate},
		{coreFoundation, "CFRelease", &lib.cfRelease},
		{coreServices, "FSEventStreamCreate", &createFn},
		{coreServices, "FSEventStreamSetDispatchQueue", &lib.streamSetQueue},
		{coreServices, "FSEventStreamStart", &lib.streamStart},
		{coreServices, "FSEventStreamStop", &lib.streamStop},
		{coreServices, "FSEventStreamInvalidate", &lib.streamInvalidate},
		{coreServices, "FSEventStreamRelease", &lib.streamRelease},
		{coreServices, "FSEventStreamGetLatestEventId", &lib.streamLatestID},
		{coreServices, "FSEventStreamFlushSync", &lib.streamFlushSync},
		{coreServices, "FSEventsGetCurrentEventId", &lib.currentEventID},
		{rtldDefault, "dispatch_queue_create", &lib.queueCreate},
		{rtldDefault, "dispatch_release", &lib.objectRelease},
		{rtldDefault, "dispatch_sync_f", &lib.syncF},
		{rtldDefault, "dispatch_semaphore_create", &lib.semCreate},
		{rtldDefault, "dispatch_semaphore_signal", &lib.semSignal},
		{rtldDefault, "dispatch_semaphore_wait", &lib.semWait},
		{rtldDefault, "write", &lib.write},
	} {
		if *sym.dst, err = dlsym(sym.handle, sym.name); err != nil {
			return nil, err
		}
	}
	fseventsStreamCreateFn = createFn
	return lib, nil
})

func cString(s string) []byte {
	return append([]byte(s), 0)
}

func dlopen(path string) (uintptr, error) {
	name := cString(path)
	handle, _, _ := libcCall(dlopenAddr, uintptr(unsafe.Pointer(&name[0])), rtldNow, 0, 0, 0, 0)
	if handle == 0 {
		return 0, fmt.Errorf(errFSEventsOpenLib, path)
	}
	return handle, nil
}

func dlsym(handle uintptr, symbol string) (uintptr, error) {
	name := cString(symbol)
	addr, _, _ := libcCall(dlsymAddr, handle, uintptr(unsafe.Pointer(&name[0])), 0, 0, 0, 0)
	if addr == 0 {
		return 0, fmt.Errorf(errFSEventsSymbol, symbol)
	}
	return addr, nil
}

type fseventsRoot struct {
	path     string
	resolved string
	prune    pruneFunc
	startID  uint64
	start    int64
	coarse   bool
}

type fseventsBirth struct {
	inode uint64
	born  int64
}

type fseventsSighting struct {
	birth fseventsBirth
	seq   uint64
}

type fseventsBirths struct {
	recent  map[string]fseventsSighting
	older   map[string]fseventsSighting
	rotated time.Time
	seq     uint64
}

func (k *fseventsBirths) last(path string) fseventsSighting {
	if sighting, ok := k.recent[path]; ok {
		return sighting
	}
	return k.older[path]
}

func (k *fseventsBirths) note(path string, birth fseventsBirth) {
	if now := time.Now(); now.Sub(k.rotated) > fseventsBirthMemory {
		k.recent, k.older, k.rotated = make(map[string]fseventsSighting), k.recent, now
	}
	k.seq++
	k.recent[path] = fseventsSighting{birth: birth, seq: k.seq}
}

func (k *fseventsBirths) announce(path string, st *unix.Stat_t, since uint64) (first bool) {
	birth := fseventsBirth{inode: st.Ino, born: st.Btim.Nano()}
	known := k.last(path)
	k.note(path, birth)
	return known.birth != birth || known.seq <= since
}

func (k *fseventsBirths) forget(path string, isDir bool) {
	if isDir {
		k.note(path, fseventsBirth{})
		return
	}
	delete(k.recent, path)
	delete(k.older, path)
}

type fseventsRecord struct {
	path  string
	flags uint32
	id    uint64
}

type fseventsStream struct {
	ref     uintptr
	array   uintptr
	strings []uintptr
}

type fseventsBackend struct {
	sink
	lib       *fseventsLib
	shared    *fseventsShared
	ctx       *fseventsContext
	queue     uintptr
	wakeR     *os.File
	wakeW     *os.File
	closeOnce sync.Once
	wg        sync.WaitGroup
	snapshot  atomic.Pointer[[]fseventsRoot]

	procMu sync.Mutex

	mu     sync.Mutex
	stream fseventsStream
	lastID uint64
	closed bool

	births    fseventsBirths
	itemMask  uint32
	loopBatch batch
	records   []fseventsRecord
	dirStack  []string
}

func newBackend(hints kernelHints) (backend, error) {
	lib, err := loadFSEvents()
	if err != nil {
		return nil, err
	}
	var pipe [pipeEnds]int
	if err := unix.Pipe(pipe[:]); err != nil {
		return nil, fmt.Errorf(errFSEventsPipe, err)
	}
	unix.CloseOnExec(pipe[0])
	unix.CloseOnExec(pipe[1])
	if err := unix.SetNonblock(pipe[0], true); err != nil {
		_ = unix.Close(pipe[0])
		_ = unix.Close(pipe[1])
		return nil, fmt.Errorf(errFSEventsPipe, err)
	}
	queue, _, _ := libcCall(lib.queueCreate, uintptr(unsafe.Pointer(unsafe.StringData(fseventsQueueLabel))), 0, 0, 0, 0, 0)
	sem, _, _ := libcCall(lib.semCreate, 0, 0, 0, 0, 0, 0)
	shared := &fseventsShared{write: lib.write, wait: lib.semWait, fd: uintptr(pipe[1]), sem: sem}
	b := &fseventsBackend{
		sink:      newSink(),
		lib:       lib,
		shared:    shared,
		ctx:       &fseventsContext{info: shared},
		queue:     queue,
		wakeR:     os.NewFile(uintptr(pipe[0]), fseventsPipeName),
		wakeW:     os.NewFile(uintptr(pipe[1]), fseventsPipeName),
		lastID:    fseventsSinceNow,
		itemMask:  fseventsMovedMask | fseventsKindBits.mask(hints.kinds()),
		loopBatch: batch{accepts: hints.accepts},
	}
	b.snapshot.Store(&[]fseventsRoot{})
	b.wg.Go(b.loop)
	return b, nil
}

func (b *fseventsBackend) close() error {
	b.closeOnce.Do(func() {
		close(b.done)
		b.mu.Lock()
		b.closed = true
		b.stopLocked()
		b.mu.Unlock()
		_ = b.wakeW.Close()
		b.wg.Wait()
		_ = b.wakeR.Close()
		_, _, _ = libcCall(b.lib.objectRelease, b.shared.sem, 0, 0, 0, 0, 0)
		_, _, _ = libcCall(b.lib.objectRelease, b.queue, 0, 0, 0, 0, 0)
	})
	return nil
}

func (b *fseventsBackend) loop() {
	var wake [fseventsWakeBufSize]byte
	for {
		if _, err := b.wakeR.Read(wake[:]); err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, os.ErrClosed) {
				b.reportError(fmt.Errorf(errFSEventsRead, err))
			}
			return
		}
		b.procMu.Lock()
		b.copyBatch()
		_, _, _ = libcCall(b.lib.semSignal, b.shared.sem, 0, 0, 0, 0, 0)
		b.process()
		b.procMu.Unlock()
	}
}

func (b *fseventsBackend) flush() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	if b.stream.ref != 0 {
		_, _, _ = libcCall(b.lib.streamFlushSync, b.stream.ref, 0, 0, 0, 0, 0)
	}
	b.mu.Unlock()
	b.procMu.Lock()
	defer b.procMu.Unlock()
	return nil
}

func (b *fseventsBackend) copyBatch() {
	n := int(b.shared.n)
	paths := unsafe.Slice((**byte)(b.shared.paths), n)
	flags := unsafe.Slice((*uint32)(b.shared.flags), n)
	ids := unsafe.Slice((*uint64)(b.shared.ids), n)
	records := b.records[:0]
	for i, p := range paths {
		f := flags[i]
		if f&(fseventsDroppedMask|b.itemMask) == 0 {
			continue
		}
		records = append(records, fseventsRecord{path: unix.BytePtrToString(p), flags: f, id: ids[i]})
	}
	b.records = records
}

func (b *fseventsBackend) watch(roots []watchRoot, prune pruneFunc) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	old := *b.snapshot.Load()
	next := slices.Clone(old)
	watched := make(map[string]int, len(old)+len(roots))
	for i, r := range old {
		watched[r.path] = i
	}
	for _, root := range roots {
		if i, ok := watched[root.path]; ok {
			next[i].prune = prune
			continue
		}
		added, err := b.resolveRoot(root.path, prune)
		if err != nil {
			return fmt.Errorf(errWatchRootMsg, root.path, err)
		}
		watched[root.path] = len(next)
		next = append(next, added)
	}
	if len(next) == len(old) {
		b.snapshot.Store(&next)
		return nil
	}
	if err := b.restartLocked(next); err != nil {
		return errors.Join(err, b.restartLocked(old))
	}
	return nil
}

func (b *fseventsBackend) resolveRoot(path string, prune pruneFunc) (fseventsRoot, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return fseventsRoot{}, fmt.Errorf(errFSEventsResolve, path, err)
	}
	var fsStat unix.Statfs_t
	if err := unix.Statfs(resolved, &fsStat); err != nil {
		return fseventsRoot{}, fmt.Errorf(errFSEventsResolve, path, err)
	}
	startID, _, _ := libcCall(b.lib.currentEventID, 0, 0, 0, 0, 0, 0)
	return fseventsRoot{
		path:     path,
		resolved: resolved,
		prune:    prune,
		startID:  uint64(startID),
		start:    time.Now().UnixNano(),
		coarse:   unix.ByteSliceToString(fsStat.Fstypename[:]) != fseventsFineFS,
	}, nil
}

func (b *fseventsBackend) extend(root watchRoot, prune pruneFunc, _ []watchRegion) error {
	return b.watch([]watchRoot{root}, prune)
}

func (b *fseventsBackend) unwatch(roots []string) {
	dropped := make(map[string]struct{}, len(roots))
	for _, root := range roots {
		dropped[root] = struct{}{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	old := *b.snapshot.Load()
	next := slices.DeleteFunc(slices.Clone(old), func(r fseventsRoot) bool {
		_, drop := dropped[r.path]
		return drop
	})
	if len(next) == len(old) {
		return
	}
	if err := b.restartLocked(next); err != nil {
		b.reportError(err)
	}
}

func (b *fseventsBackend) stopLocked() {
	s := b.stream
	if s.ref == 0 {
		return
	}
	lib := b.lib
	_, _, _ = libcCall(lib.streamStop, s.ref, 0, 0, 0, 0, 0)
	_, _, _ = libcCall(lib.streamInvalidate, s.ref, 0, 0, 0, 0, 0)
	_, _, _ = libcCall(lib.syncF, b.queue, 0, fseventsNoopAddr, 0, 0, 0)
	last, _, _ := libcCall(lib.streamLatestID, s.ref, 0, 0, 0, 0, 0)
	b.lastID = uint64(last)
	b.releaseStream(s)
	b.stream = fseventsStream{}
}

func (b *fseventsBackend) releaseStream(s fseventsStream) {
	lib := b.lib
	if s.ref != 0 {
		_, _, _ = libcCall(lib.streamRelease, s.ref, 0, 0, 0, 0, 0)
	}
	if s.array != 0 {
		_, _, _ = libcCall(lib.cfRelease, s.array, 0, 0, 0, 0, 0)
	}
	for _, str := range s.strings {
		_, _, _ = libcCall(lib.cfRelease, str, 0, 0, 0, 0, 0)
	}
}

func (b *fseventsBackend) restartLocked(roots []fseventsRoot) error {
	b.stopLocked()
	b.snapshot.Store(&roots)
	if len(roots) == 0 {
		return nil
	}
	lib := b.lib
	s := fseventsStream{strings: make([]uintptr, 0, len(roots))}
	for _, r := range roots {
		name := cString(r.resolved)
		str, _, _ := libcCall(lib.cfStringCreate, 0, uintptr(unsafe.Pointer(&name[0])), cfStringEncodingUTF8, 0, 0, 0)
		if str == 0 {
			b.releaseStream(s)
			return fmt.Errorf(errFSEventsPath, r.resolved)
		}
		s.strings = append(s.strings, str)
	}
	s.array, _, _ = libcCall(lib.cfArrayCreate, 0, uintptr(unsafe.Pointer(&s.strings[0])), uintptr(len(s.strings)), 0, 0, 0)
	s.ref, _, _ = libcCall(fseventsCreateAddr, 0, fseventsCallbackAddr, uintptr(unsafe.Pointer(b.ctx)), s.array, uintptr(b.lastID), fseventsCreateFlags)
	if s.ref == 0 {
		b.releaseStream(s)
		return fmt.Errorf(errFSEventsCreate, len(roots))
	}
	_, _, _ = libcCall(lib.streamSetQueue, s.ref, b.queue, 0, 0, 0, 0)
	if ok, _, _ := libcCall(lib.streamStart, s.ref, 0, 0, 0, 0, 0); ok&cBooleanMask == 0 {
		_, _, _ = libcCall(lib.streamInvalidate, s.ref, 0, 0, 0, 0, 0)
		b.releaseStream(s)
		return fmt.Errorf(errFSEventsStart, len(roots))
	}
	b.stream = s
	return nil
}

func (b *fseventsBackend) process() {
	bt := &b.loopBatch
	roots := *b.snapshot.Load()
	for _, rec := range b.records {
		if rec.flags&fseventsDroppedMask != 0 {
			bt.fail(ErrOverflow)
			continue
		}
		for i := range roots {
			root := &roots[i]
			rel, ok := relUnder(root.resolved, rec.path, pathSep)
			if !ok || rec.id <= root.startID {
				continue
			}
			path := joinPath(root.path, rel)
			var st *unix.Stat_t
			if rec.flags&fseventsMovedMask != 0 || root.fresh() {
				st = lstat(path)
			}
			if rel == "" && st == nil && rec.flags&(fseventsItemRemoved|fseventsItemRenamed) != 0 {
				bt.addRootDeletion(path, scopeRootGone)
				continue
			}
			flags := rec.flags
			if st != nil && root.fresh() {
				flags = withoutHistory(st, flags, root)
			}
			b.classify(path, flags, st, root.prune, bt)
		}
	}
	clear(b.records)
	b.records = b.records[:0]
	b.deliver(bt)
}

func lstat(path string) *unix.Stat_t {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return nil
	}
	return &st
}

func (r *fseventsRoot) fresh() bool {
	return time.Now().UnixNano()-r.start <= int64(fseventsHistoryWindow)
}

func withoutHistory(st *unix.Stat_t, flags uint32, root *fseventsRoot) uint32 {
	if root.predates(st.Btim.Nano()) {
		flags &^= fseventsItemCreated
	}
	if root.predates(max(st.Mtim.Nano(), st.Ctim.Nano())) {
		flags &^= fseventsItemModified | fseventsItemRenamed | fseventsAttribMask
	}
	return flags
}

func (r *fseventsRoot) predates(changed int64) bool {
	if r.coarse {
		return changed/int64(time.Second) < r.start/int64(time.Second)
	}
	return changed < r.start
}

func (b *fseventsBackend) classify(path string, f uint32, st *unix.Stat_t, prune pruneFunc, bt *batch) {
	isDir := f&fseventsItemIsDir != 0
	changed := fseventsKindBits.kinds(f)
	moved := f & fseventsMovedMask
	switch {
	case moved == 0:
		bt.addKinds(path, changed, isDir)
	case moved == fseventsItemRemoved, moved != fseventsItemCreated && st == nil:
		b.births.forget(path, isDir)
		left := Delete
		if moved&fseventsItemRemoved == 0 {
			left = MoveOut
		}
		bt.add(path, left, isDir)
	default:
		since := b.births.last(path).seq
		if st == nil || b.births.announce(path, st, 0) {
			arrived := Create
			if moved&^fseventsItemRemoved == fseventsItemRenamed {
				arrived = MoveIn
			}
			bt.add(path, arrived, isDir)
			if isDir {
				b.dirStack = adoptTree(path, prune, func(entry string, isDir bool) {
					if st := lstat(entry); st == nil || b.births.announce(entry, st, since) {
						bt.add(entry, Create, isDir)
					}
				}, bt, b.dirStack)
			}
		}
		bt.addKinds(path, changed, isDir)
	}
}
