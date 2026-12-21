//go:build darwin && cgo && !fsd_poll

package fsd

/*
#cgo LDFLAGS: -framework CoreServices
#include <CoreServices/CoreServices.h>
#include <dispatch/dispatch.h>
#include <stdint.h>
#include <stdlib.h>

extern void fsdEventsCallback(uintptr_t handle, size_t n, char **paths, FSEventStreamEventFlags *flags, FSEventStreamEventId *ids);

static void fsd_callback(ConstFSEventStreamRef stream, void *info, size_t n, void *paths, const FSEventStreamEventFlags flags[], const FSEventStreamEventId ids[]) {
	fsdEventsCallback((uintptr_t)info, n, (char **)paths, (FSEventStreamEventFlags *)flags, (FSEventStreamEventId *)ids);
}

static FSEventStreamRef fsd_create(uintptr_t handle, char **paths, CFIndex n, FSEventStreamEventId since, FSEventStreamCreateFlags flags) {
	CFStringRef strs[n];
	for (CFIndex i = 0; i < n; i++) {
		strs[i] = CFStringCreateWithCString(NULL, paths[i], kCFStringEncodingUTF8);
	}
	CFArrayRef arr = CFArrayCreate(NULL, (const void **)strs, n, &kCFTypeArrayCallBacks);
	for (CFIndex i = 0; i < n; i++) {
		CFRelease(strs[i]);
	}
	FSEventStreamContext ctx = {0, (void *)handle, NULL, NULL, NULL};
	FSEventStreamRef stream = FSEventStreamCreate(NULL, fsd_callback, &ctx, arr, since, 0.0, flags);
	CFRelease(arr);
	return stream;
}

static Boolean fsd_start(FSEventStreamRef stream, dispatch_queue_t queue) {
	FSEventStreamSetDispatchQueue(stream, queue);
	return FSEventStreamStart(stream);
}

static void fsd_noop(void *ctx) {}

static FSEventStreamEventId fsd_stop(FSEventStreamRef stream, dispatch_queue_t queue) {
	FSEventStreamStop(stream);
	FSEventStreamInvalidate(stream);
	dispatch_sync_f(queue, NULL, fsd_noop);
	FSEventStreamEventId last = FSEventStreamGetLatestEventId(stream);
	FSEventStreamRelease(stream);
	return last;
}

static dispatch_queue_t fsd_queue(void) {
	return dispatch_queue_create("fsd", DISPATCH_QUEUE_SERIAL);
}

static void fsd_queue_release(dispatch_queue_t queue) {
	dispatch_release(queue);
}
*/
import "C"

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/cgo"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"
)

const (
	fseventsSinceNow       = ^uint64(0)
	fseventsFlagNoDefer    = 0x00000002
	fseventsFlagFileEvents = 0x00000010
	fseventsCreateFlags    = fseventsFlagNoDefer | fseventsFlagFileEvents
	fseventsMustScanSubs   = 0x00000001
	fseventsUserDropped    = 0x00000002
	fseventsKernelDropped  = 0x00000004
	fseventsItemCreated    = 0x00000100
	fseventsItemRemoved    = 0x00000200
	fseventsItemRenamed    = 0x00000800
	fseventsItemModified   = 0x00001000
	fseventsItemIsDir      = 0x00020000
	fseventsDroppedMask    = fseventsMustScanSubs | fseventsUserDropped | fseventsKernelDropped
	fseventsItemMask       = fseventsItemCreated | fseventsItemRemoved | fseventsItemRenamed | fseventsItemModified
	errFSEventsResolve     = "resolve watch root %q: %w"
	errFSEventsCreate      = "fsd: create FSEvents stream for %d roots"
	errFSEventsStart       = "fsd: start FSEvents stream for %d roots"
)

type fseventsRoot struct {
	path     string
	resolved string
	prune    pruneFunc
}

type fseventsBackend struct {
	sink
	handle    cgo.Handle
	queue     C.dispatch_queue_t
	closeOnce sync.Once

	snapshot atomic.Pointer[[]fseventsRoot]

	mu     sync.Mutex
	stream C.FSEventStreamRef
	lastID uint64
	closed bool

	loopBatch batch
	dirStack  []string
}

func newBackend() (backend, error) {
	b := &fseventsBackend{
		sink:   newSink(),
		queue:  C.fsd_queue(),
		lastID: fseventsSinceNow,
	}
	b.snapshot.Store(&[]fseventsRoot{})
	b.handle = cgo.NewHandle(b)
	return b, nil
}

func (b *fseventsBackend) close() error {
	b.closeOnce.Do(func() {
		close(b.done)
		b.mu.Lock()
		b.closed = true
		b.stopLocked()
		b.mu.Unlock()
		C.fsd_queue_release(b.queue)
		b.handle.Delete()
		close(b.out)
		close(b.errs)
	})
	return nil
}

func (b *fseventsBackend) watch(root string, prune pruneFunc) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	old := *b.snapshot.Load()
	if i := slices.IndexFunc(old, func(r fseventsRoot) bool { return r.path == root }); i >= 0 {
		roots := slices.Clone(old)
		roots[i].prune = prune
		b.snapshot.Store(&roots)
		return nil
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return fmt.Errorf(errFSEventsResolve, root, err)
	}
	roots := append(slices.Clone(old), fseventsRoot{path: root, resolved: resolved, prune: prune})
	if err := b.restartLocked(roots); err != nil {
		return errors.Join(err, b.restartLocked(old))
	}
	return nil
}

func (b *fseventsBackend) unwatch(root string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	old := *b.snapshot.Load()
	roots := slices.DeleteFunc(slices.Clone(old), func(r fseventsRoot) bool { return r.path == root })
	if len(roots) == len(old) {
		return
	}
	if err := b.restartLocked(roots); err != nil {
		b.reportError(err)
	}
}

func (b *fseventsBackend) stopLocked() {
	if b.stream == nil {
		return
	}
	b.lastID = uint64(C.fsd_stop(b.stream, b.queue))
	b.stream = nil
}

func (b *fseventsBackend) restartLocked(roots []fseventsRoot) error {
	b.stopLocked()
	b.snapshot.Store(&roots)
	if len(roots) == 0 {
		return nil
	}
	paths := make([]*C.char, 0, len(roots))
	for _, r := range roots {
		paths = append(paths, C.CString(r.resolved))
	}
	defer func() {
		for _, p := range paths {
			C.free(unsafe.Pointer(p))
		}
	}()
	stream := C.fsd_create(C.uintptr_t(b.handle), &paths[0], C.CFIndex(len(paths)), C.FSEventStreamEventId(b.lastID), fseventsCreateFlags)
	if stream == nil {
		return fmt.Errorf(errFSEventsCreate, len(paths))
	}
	if C.fsd_start(stream, b.queue) == 0 {
		C.FSEventStreamInvalidate(stream)
		C.FSEventStreamRelease(stream)
		return fmt.Errorf(errFSEventsStart, len(paths))
	}
	b.stream = stream
	return nil
}

//export fsdEventsCallback
func fsdEventsCallback(handle C.uintptr_t, n C.size_t, paths **C.char, flags *C.FSEventStreamEventFlags, _ *C.FSEventStreamEventId) {
	b := cgo.Handle(handle).Value().(*fseventsBackend) //nolint:errcheck,forcetypeassert // the handle always wraps the backend
	b.process(unsafe.Slice(paths, n), unsafe.Slice(flags, n))
}

func (b *fseventsBackend) process(paths []*C.char, flags []C.FSEventStreamEventFlags) {
	bt := &b.loopBatch
	roots := *b.snapshot.Load()
	for i, p := range paths {
		f := uint32(flags[i])
		if f&fseventsDroppedMask != 0 {
			bt.fail(ErrOverflow)
			continue
		}
		if f&fseventsItemMask == 0 {
			continue
		}
		path, prune, ok := translate(roots, C.GoString(p))
		if !ok {
			continue
		}
		b.classify(path, f, prune, bt)
	}
	b.deliver(bt)
}

func translate(roots []fseventsRoot, reported string) (string, pruneFunc, bool) {
	for _, r := range roots {
		rel, ok := relUnder(r.resolved, reported, pathSep)
		if !ok {
			continue
		}
		if rel == "" {
			return r.path, r.prune, true
		}
		return r.path + string(pathSep) + rel, r.prune, true
	}
	return "", nil, false
}

func (b *fseventsBackend) classify(path string, f uint32, prune pruneFunc, bt *batch) {
	isDir := f&fseventsItemIsDir != 0
	created := f&fseventsItemCreated != 0
	removed := f&fseventsItemRemoved != 0
	renamed := f&fseventsItemRenamed != 0
	modified := f&fseventsItemModified != 0 && !isDir
	switch {
	case !created && !removed && !renamed:
		if modified {
			bt.add(path, Modify, false)
		}
	case created && !removed && !renamed:
		b.created(path, isDir, modified, prune, bt)
	case removed && !created && !renamed:
		bt.add(path, Delete, isDir)
	default:
		if _, err := os.Lstat(path); err == nil {
			b.created(path, isDir, modified, prune, bt)
		} else {
			bt.add(path, Delete, isDir)
		}
	}
}

func (b *fseventsBackend) created(path string, isDir, modified bool, prune pruneFunc, bt *batch) {
	bt.add(path, Create, isDir)
	if isDir {
		b.dirStack = adoptTree(path, prune, bt, b.dirStack)
		return
	}
	if modified {
		bt.add(path, Modify, false)
	}
}
