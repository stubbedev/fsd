package fsd

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

const (
	fakeErrorBuffer  = 16
	fakeEventBuffer  = 64
	fakeEventTimeout = time.Second
	fakeQuietTime    = 150 * time.Millisecond
	fakeDebounce     = 40 * time.Millisecond
)

type fakeBackend struct {
	eventsCh   chan rawEvent
	errsCh     chan error
	closeOne   sync.Once
	mu         sync.Mutex
	watched    map[string]pruneFunc
	watchErrs  map[string]error
	full       int
	closedFlag bool
	hints      kernelHints
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		eventsCh:  make(chan rawEvent, backendEventBuffer),
		errsCh:    make(chan error, fakeErrorBuffer),
		watched:   make(map[string]pruneFunc),
		watchErrs: make(map[string]error),
	}
}

func (f *fakeBackend) watch(roots []watchRoot, prune pruneFunc) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closedFlag {
		return ErrClosed
	}
	for _, root := range roots {
		if err := f.watchErrs[root.path]; err != nil {
			return err
		}
		f.full++
		f.watched[root.path] = prune
	}
	return nil
}

func (f *fakeBackend) extend(root watchRoot, prune pruneFunc, _ []watchRegion) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closedFlag {
		return ErrClosed
	}
	if err := f.watchErrs[root.path]; err != nil {
		return err
	}
	f.watched[root.path] = prune
	return nil
}

func (f *fakeBackend) fullWatches() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.full
}

func (f *fakeBackend) unwatch(roots []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, root := range roots {
		delete(f.watched, root)
	}
}

func (f *fakeBackend) events() <-chan rawEvent { return f.eventsCh }

func (f *fakeBackend) flush() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closedFlag {
		return ErrClosed
	}
	return nil
}

func (f *fakeBackend) errors() <-chan error { return f.errsCh }

func (f *fakeBackend) close() error {
	f.closeOne.Do(func() {
		f.mu.Lock()
		f.closedFlag = true
		f.mu.Unlock()
		close(f.eventsCh)
		close(f.errsCh)
	})
	return nil
}

func (f *fakeBackend) push(t *testing.T, kind EventKind, path string, isDir bool) {
	t.Helper()
	if !f.hints.accepts(kind, path) {
		return
	}
	select {
	case f.eventsCh <- rawEvent{path: path, kind: kind, isDir: isDir}:
	default:
		t.Fatal("fake backend channel full")
	}
}

func (f *fakeBackend) pushErr(t *testing.T, err error) {
	t.Helper()
	f.errsCh <- err
}

func newFakeWatcher(tb testing.TB, base string, fb *fakeBackend, opts ...Option) *Watcher {
	tb.Helper()
	opts = append([]Option{WithBaseDir(base), WithBuffer(fakeEventBuffer)}, opts...)
	w, err := newWatcher(func(hints kernelHints) (backend, error) {
		fb.hints = hints
		return fb, nil
	}, opts...)
	if err != nil {
		tb.Fatalf("new watcher: %v", err)
	}
	tb.Cleanup(func() { _ = w.Close() })
	return w
}

func waitEvent(t *testing.T, w *Watcher, timeout time.Duration) Event {
	t.Helper()
	select {
	case ev, ok := <-w.Events():
		if !ok {
			t.Fatal("events channel closed")
		}
		return ev
	case <-time.After(timeout):
		t.Fatal("timed out waiting for event")
		return Event{}
	}
}

func assertNoEvent(t *testing.T, w *Watcher, wait time.Duration) {
	t.Helper()
	select {
	case ev := <-w.Events():
		t.Fatalf("unexpected event: %+v", ev)
	case err := <-w.Errors():
		t.Fatalf("unexpected error: %v", err)
	case <-time.After(wait):
	}
}

func TestWatcherFilters(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb,
		WithPaths("**"),
		WithInclude("src/**/*.go"),
		WithExclude("**/vendor/**"),
		WithKinds(Create, Modify),
		WithFilter(func(ev Event) bool { return filepath.Base(ev.Path) != "skip.go" }),
	)
	created := filepath.Join(base, "src", "a.go")
	fb.push(t, Create, created, false)
	ev := waitEvent(t, w, fakeEventTimeout)
	if ev.Kind != Create || ev.Path != created || ev.IsDir {
		t.Fatalf("event = %+v", ev)
	}
	fb.push(t, Modify, created, false)
	ev = waitEvent(t, w, fakeEventTimeout)
	if ev.Kind != Modify || ev.Path != created {
		t.Fatalf("event = %+v", ev)
	}
	fb.push(t, Delete, created, false)
	fb.push(t, Create, filepath.Join(base, "src", "skip.go"), false)
	fb.push(t, Create, filepath.Join(base, "src", "vendor", "v.go"), false)
	fb.push(t, Create, filepath.Join(base, "other", "a.go"), false)
	fb.push(t, Create, filepath.Join(base, "src", "b.txt"), false)
	assertNoEvent(t, w, fakeQuietTime)
}

func TestWatcherAddRemove(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	for _, name := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(base, name), testDirPerm); err != nil {
			t.Fatal(err)
		}
	}
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("a/**"))
	fb.push(t, Create, filepath.Join(base, "a", "x.go"), false)
	if ev := waitEvent(t, w, fakeEventTimeout); ev.Path != filepath.Join(base, "a", "x.go") {
		t.Fatalf("event = %+v", ev)
	}
	if err := w.Add("b/**/*.go"); err != nil {
		t.Fatal(err)
	}
	fb.push(t, Create, filepath.Join(base, "b", "y.go"), false)
	if ev := waitEvent(t, w, fakeEventTimeout); ev.Path != filepath.Join(base, "b", "y.go") {
		t.Fatalf("event = %+v", ev)
	}
	if err := w.Remove("b/**/*.go"); err != nil {
		t.Fatal(err)
	}
	fb.push(t, Create, filepath.Join(base, "b", "z.go"), false)
	assertNoEvent(t, w, fakeQuietTime)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Add("a/**"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Add after Close = %v, want ErrClosed", err)
	}
	if err := w.Remove("a/**"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Remove after Close = %v, want ErrClosed", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
}

func TestWatcherMinimalRoots(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	nested := filepath.Join(base, "a", "b")
	if err := os.MkdirAll(nested, testDirPerm); err != nil {
		t.Fatal(err)
	}
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb)
	if err := w.Add("a/**"); err != nil {
		t.Fatal(err)
	}
	fb.mu.Lock()
	if len(fb.watched) != 1 {
		t.Fatalf("watched = %v", fb.watched)
	}
	fb.mu.Unlock()
	if err := w.Add("a/b/**"); err != nil {
		t.Fatal(err)
	}
	fb.mu.Lock()
	if len(fb.watched) != 1 {
		t.Fatalf("nested root added a watch: %v", fb.watched)
	}
	fb.mu.Unlock()
	if err := w.Remove("a/**"); err != nil {
		t.Fatal(err)
	}
	fb.mu.Lock()
	_, hasNested := fb.watched[nested]
	if len(fb.watched) != 1 || !hasNested {
		t.Fatalf("watched = %v, want only %q", fb.watched, nested)
	}
	fb.mu.Unlock()
}

func TestWatcherDebounce(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("**"), WithDebounce(fakeDebounce))
	pathA := filepath.Join(base, "a.go")
	pathB := filepath.Join(base, "b.go")
	fb.push(t, Create, pathA, false)
	fb.push(t, Create, pathA, false)
	fb.push(t, Modify, pathA, false)
	fb.push(t, Create, pathB, false)
	var got []Event
	for range 3 {
		got = append(got, waitEvent(t, w, fakeEventTimeout))
	}
	if len(got) != 3 {
		t.Fatalf("events = %v", got)
	}
	if got[0].Kind != Create || got[0].Path != pathA {
		t.Fatalf("first = %+v", got[0])
	}
	if got[1].Kind != Modify || got[1].Path != pathA {
		t.Fatalf("second = %+v", got[1])
	}
	if got[2].Kind != Create || got[2].Path != pathB {
		t.Fatalf("third = %+v", got[2])
	}
	assertNoEvent(t, w, fakeQuietTime)
}

func TestWatcherInitialEvents(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	if err := os.Mkdir(filepath.Join(base, "sub"), testDirPerm); err != nil {
		t.Fatal(err)
	}
	files := []string{
		filepath.Join(base, "a.go"),
		filepath.Join(base, "b.txt"),
		filepath.Join(base, "sub", "c.go"),
	}
	for _, path := range files {
		if err := os.WriteFile(path, []byte("x"), testFilePerm); err != nil {
			t.Fatal(err)
		}
	}
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("**/*.go"), WithInitialEvents())
	first := waitEvent(t, w, fakeEventTimeout)
	second := waitEvent(t, w, fakeEventTimeout)
	if first.Kind != Create || first.Path != filepath.Join(base, "a.go") || first.IsDir {
		t.Fatalf("first = %+v", first)
	}
	if second.Kind != Create || second.Path != filepath.Join(base, "sub", "c.go") || second.IsDir {
		t.Fatalf("second = %+v", second)
	}
	assertNoEvent(t, w, fakeQuietTime)
}

func TestWatcherPrune(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	fb := newFakeBackend()
	newFakeWatcher(t, base, fb,
		WithPaths("**"),
		WithInclude("src/**"),
		WithExclude("**/node_modules/**"),
	)
	fb.mu.Lock()
	prune := fb.watched[base]
	fb.mu.Unlock()
	if prune == nil {
		t.Fatal("backend watch not called with base root")
	}
	if !prune(filepath.Join(base, "node_modules")) {
		t.Error("node_modules should be pruned by exclude")
	}
	if !prune(filepath.Join(base, "src", "node_modules")) {
		t.Error("nested node_modules should be pruned by exclude")
	}
	if !prune(filepath.Join(base, "other")) {
		t.Error("other should be pruned by include")
	}
	if prune(filepath.Join(base, "src")) {
		t.Error("src should not be pruned")
	}
}

func TestWatcherAddWatchesAllPatternsOrNone(t *testing.T) {
	t.Parallel()
	for name, bad := range map[string]string{"an invalid pattern": "b/[", "a root that cannot be watched": "b/**"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			base := t.TempDir()
			good, failing := filepath.Join(base, "a"), filepath.Join(base, "b")
			for _, dir := range []string{good, failing} {
				if err := os.Mkdir(dir, testDirPerm); err != nil {
					t.Fatal(err)
				}
			}
			fb := newFakeBackend()
			fb.watchErrs[failing] = errors.New("boom")
			w := newFakeWatcher(t, base, fb)
			if err := w.Add("a/**", bad); err == nil {
				t.Fatal("Add should fail")
			}
			fb.mu.Lock()
			_, left := fb.watched[good]
			fb.mu.Unlock()
			if left {
				t.Fatal("a pattern of the failed call is still watched")
			}
			if err := w.Add("a/**"); err != nil {
				t.Fatal(err)
			}
			fb.mu.Lock()
			_, watched := fb.watched[good]
			fb.mu.Unlock()
			if !watched {
				t.Fatal("the pattern cannot be added on its own after the failed call")
			}
		})
	}
}

func TestWatcherAddErrorRollback(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	for _, name := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(base, name), testDirPerm); err != nil {
			t.Fatal(err)
		}
	}
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("a/**"))
	fb.mu.Lock()
	fb.watchErrs[filepath.Join(base, "b")] = errors.New("boom")
	fb.mu.Unlock()
	if err := w.Add("b/**"); err == nil {
		t.Fatal("Add should fail")
	}
	fb.mu.Lock()
	if _, ok := fb.watched[filepath.Join(base, "b")]; ok {
		t.Fatal("failed root left watched")
	}
	if _, ok := fb.watched[filepath.Join(base, "a")]; !ok {
		t.Fatal("existing root lost")
	}
	fb.mu.Unlock()
	fb.push(t, Create, filepath.Join(base, "a", "x.go"), false)
	if ev := waitEvent(t, w, fakeEventTimeout); ev.Path != filepath.Join(base, "a", "x.go") {
		t.Fatalf("event = %+v", ev)
	}
	fb.push(t, Create, filepath.Join(base, "b", "y.go"), false)
	assertNoEvent(t, w, fakeQuietTime)
}

func TestWatcherErrors(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("**"))
	want := errors.New("backend failure")
	fb.pushErr(t, want)
	select {
	case got := <-w.Errors():
		if !errors.Is(got, want) {
			t.Fatalf("error = %v, want %v", got, want)
		}
	case <-time.After(fakeEventTimeout):
		t.Fatal("timed out waiting for error")
	}
}

func TestOptionValidation(t *testing.T) {
	t.Parallel()
	if _, err := New(WithKinds()); err == nil {
		t.Error("empty kinds should fail")
	}
	if _, err := New(WithKinds(EventKind(99))); err == nil {
		t.Error("unknown kind should fail")
	}
	if _, err := New(WithFilter(nil)); err == nil {
		t.Error("nil filter should fail")
	}
	if _, err := New(WithDebounce(-time.Second)); err == nil {
		t.Error("negative debounce should fail")
	}
	if _, err := New(WithBuffer(0)); err == nil {
		t.Error("zero buffer should fail")
	}
	if _, err := New(WithPaths("[bad")); err == nil {
		t.Error("bad pattern should fail")
	}
	if _, err := New(WithExclude("[bad")); err == nil {
		t.Error("bad exclude should fail")
	}
}

func TestWatcherUndrainedErrorsDoNotBlockEvents(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("**"))
	backendErr := errors.New("backend failure")
	const sent = defaultErrorBuffer + 3
	for range sent {
		fb.pushErr(t, backendErr)
	}
	path := filepath.Join(base, "a.go")
	fb.push(t, Create, path, false)
	if ev := waitEvent(t, w, fakeEventTimeout); ev.Path != path {
		t.Fatalf("event = %+v", ev)
	}
	var accounted uint64
	deadline := time.After(fakeEventTimeout)
	for accounted < sent {
		select {
		case err := <-w.Errors():
			if de, ok := errors.AsType[*DroppedErrorsError](err); ok {
				accounted += de.Count
				continue
			}
			if !errors.Is(err, backendErr) {
				t.Fatalf("error = %v, want %v", err, backendErr)
			}
			accounted++
		case <-deadline:
			t.Fatalf("accounted for %d of %d errors", accounted, sent)
		default:
			fb.push(t, Create, path, false)
			waitEvent(t, w, fakeEventTimeout)
		}
	}
	if accounted != sent {
		t.Fatalf("accounted for %d errors, want %d", accounted, sent)
	}
}

func TestWatcherRollbackRestoresRetainedPrune(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	for _, name := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(base, name), testDirPerm); err != nil {
			t.Fatal(err)
		}
	}
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("a/x/**"))
	rootA := filepath.Join(base, "a")
	fb.mu.Lock()
	fb.watchErrs[filepath.Join(base, "b")] = errors.New("boom")
	fb.mu.Unlock()
	if err := w.Add("a/y/**", "b/**"); err == nil {
		t.Fatal("Add should fail")
	}
	fb.mu.Lock()
	prune := fb.watched[rootA]
	fb.mu.Unlock()
	if !prune(filepath.Join(rootA, "y")) {
		t.Fatal("retained root kept the prune of the failed Add")
	}
}

func TestFlushHandsOverQueuedEventsInOrder(t *testing.T) {
	base := t.TempDir()
	fb := newFakeBackend()
	const buffer = 8
	w := newFakeWatcher(t, base, fb, WithPaths("**"), WithBuffer(buffer))
	paths := make([]string, buffer)
	for i := range paths {
		paths[i] = filepath.Join(base, strconv.Itoa(i))
		fb.push(t, Create, paths[i], false)
	}
	var got []string
	if err := w.Flush(func(ev Event) { got = append(got, ev.Path) }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, paths) {
		t.Fatalf("flushed %v, want %v", got, paths)
	}
	select {
	case ev := <-w.Events():
		t.Fatalf("event %+v left behind after a flush", ev)
	default:
	}
}

func TestFlushEmitsDebouncedEventsWithoutWaiting(t *testing.T) {
	base := t.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("**"), WithDebounce(time.Hour))
	path := filepath.Join(base, "a")
	fb.push(t, Create, path, false)
	fb.push(t, Modify, path, false)
	var got []Event
	if err := w.Flush(func(ev Event) { got = append(got, ev) }); err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 || got[len(got)-1].Path != path {
		t.Fatalf("flushed %+v, want the debounced change to %s", got, path)
	}
}

func TestFlushReportsAnOverflowItCaused(t *testing.T) {
	base := t.TempDir()
	fb := newFakeBackend()
	const buffer = 2
	w := newFakeWatcher(t, base, fb, WithPaths("**"), WithBuffer(buffer))
	for i := range 4 * buffer {
		fb.push(t, Create, filepath.Join(base, strconv.Itoa(i)), false)
	}
	count := 0
	if err := w.Flush(func(Event) { count++ }); err != nil {
		t.Fatal(err)
	}
	if count != buffer {
		t.Fatalf("flushed %d events, want the %d that fit", count, buffer)
	}
	select {
	case err := <-w.Errors():
		if !errors.Is(err, ErrOverflow) {
			t.Fatalf("error = %v, want ErrOverflow", err)
		}
	default:
		t.Fatal("the overflow was not reported by the time flush returned")
	}
}

func TestDebounceKeepsTheOrderOfWhatHappenedLast(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("**"), WithDebounce(fakeDebounce))
	path := filepath.Join(base, "replaced")
	for _, kind := range []EventKind{Create, Modify, Delete, Create} {
		fb.push(t, kind, path, false)
	}
	for _, want := range []EventKind{Modify, Delete, Create} {
		if ev := waitEvent(t, w, fakeEventTimeout); ev.Kind != want {
			t.Fatalf("event = %s, want %s", ev.Kind, want)
		}
	}
	assertNoEvent(t, w, fakeQuietTime)
}

func TestDebounceOfABusyPathDoesNotHoldBackAQuietOne(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("**"), WithDebounce(fakeDebounce))
	quiet := filepath.Join(base, "quiet")
	busy := filepath.Join(base, "busy")
	fb.push(t, Modify, quiet, false)
	writes := time.NewTicker(fakeDebounce / 8)
	defer writes.Stop()
	deadline := time.After(fakeEventTimeout)
	for {
		select {
		case ev := <-w.Events():
			if ev.Path == quiet {
				return
			}
		case <-writes.C:
			fb.push(t, Modify, busy, false)
		case <-deadline:
			t.Fatal("the quiet path was held back while another path was busy")
		}
	}
}
