package fsd

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type fakeBackend struct {
	eventsCh   chan rawEvent
	errsCh     chan error
	closeOne   sync.Once
	mu         sync.Mutex
	watched    map[string]pruneFunc
	refreshes  map[string]int
	unwatched  []string
	watchErrs  map[string]error
	closedFlag bool
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		eventsCh:  make(chan rawEvent, 1024),
		errsCh:    make(chan error, 16),
		watched:   make(map[string]pruneFunc),
		refreshes: make(map[string]int),
		watchErrs: make(map[string]error),
	}
}

func (f *fakeBackend) watch(root string, prune pruneFunc) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closedFlag {
		return ErrClosed
	}
	if err := f.watchErrs[root]; err != nil {
		return err
	}
	f.watched[root] = prune
	return nil
}

func (f *fakeBackend) refresh(root string, prune pruneFunc) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closedFlag {
		return ErrClosed
	}
	if err := f.watchErrs[root]; err != nil {
		return err
	}
	f.watched[root] = prune
	f.refreshes[root]++
	return nil
}

func (f *fakeBackend) unwatch(root string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.watched, root)
	f.unwatched = append(f.unwatched, root)
	return nil
}

func (f *fakeBackend) events() <-chan rawEvent { return f.eventsCh }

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
	opts = append([]Option{WithBaseDir(base), WithBuffer(64)}, opts...)
	w, err := newWatcher(func() (backend, error) { return fb, nil }, opts...)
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
	ev := waitEvent(t, w, time.Second)
	if ev.Kind != Create || ev.Path != created || ev.IsDir {
		t.Fatalf("event = %+v", ev)
	}
	fb.push(t, Modify, created, false)
	ev = waitEvent(t, w, time.Second)
	if ev.Kind != Modify || ev.Path != created {
		t.Fatalf("event = %+v", ev)
	}
	fb.push(t, Delete, created, false)
	fb.push(t, Create, filepath.Join(base, "src", "skip.go"), false)
	fb.push(t, Create, filepath.Join(base, "src", "vendor", "v.go"), false)
	fb.push(t, Create, filepath.Join(base, "other", "a.go"), false)
	fb.push(t, Create, filepath.Join(base, "src", "b.txt"), false)
	assertNoEvent(t, w, 150*time.Millisecond)
}

func TestWatcherAddRemove(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	for _, name := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(base, name), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("a/**"))
	fb.push(t, Create, filepath.Join(base, "a", "x.go"), false)
	if ev := waitEvent(t, w, time.Second); ev.Path != filepath.Join(base, "a", "x.go") {
		t.Fatalf("event = %+v", ev)
	}
	if err := w.Add("b/**/*.go"); err != nil {
		t.Fatal(err)
	}
	fb.push(t, Create, filepath.Join(base, "b", "y.go"), false)
	if ev := waitEvent(t, w, time.Second); ev.Path != filepath.Join(base, "b", "y.go") {
		t.Fatalf("event = %+v", ev)
	}
	if err := w.Remove("b/**/*.go"); err != nil {
		t.Fatal(err)
	}
	fb.push(t, Create, filepath.Join(base, "b", "z.go"), false)
	assertNoEvent(t, w, 150*time.Millisecond)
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
	if err := os.MkdirAll(nested, 0o755); err != nil {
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
	w := newFakeWatcher(t, base, fb, WithPaths("**"), WithDebounce(40*time.Millisecond))
	pathA := filepath.Join(base, "a.go")
	pathB := filepath.Join(base, "b.go")
	fb.push(t, Create, pathA, false)
	fb.push(t, Create, pathA, false)
	fb.push(t, Modify, pathA, false)
	fb.push(t, Create, pathB, false)
	var got []Event
	for range 3 {
		got = append(got, waitEvent(t, w, time.Second))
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
	assertNoEvent(t, w, 120*time.Millisecond)
}

func TestWatcherInitialEvents(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	if err := os.Mkdir(filepath.Join(base, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	files := []string{
		filepath.Join(base, "a.go"),
		filepath.Join(base, "b.txt"),
		filepath.Join(base, "sub", "c.go"),
	}
	for _, path := range files {
		if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("**/*.go"), WithInitialEvents())
	first := waitEvent(t, w, time.Second)
	second := waitEvent(t, w, time.Second)
	if first.Kind != Create || first.Path != filepath.Join(base, "a.go") || first.IsDir {
		t.Fatalf("first = %+v", first)
	}
	if second.Kind != Create || second.Path != filepath.Join(base, "sub", "c.go") || second.IsDir {
		t.Fatalf("second = %+v", second)
	}
	assertNoEvent(t, w, 120*time.Millisecond)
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

func TestWatcherAddErrorRollback(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	for _, name := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(base, name), 0o755); err != nil {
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
	if ev := waitEvent(t, w, time.Second); ev.Path != filepath.Join(base, "a", "x.go") {
		t.Fatalf("event = %+v", ev)
	}
	fb.push(t, Create, filepath.Join(base, "b", "y.go"), false)
	assertNoEvent(t, w, 150*time.Millisecond)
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
	case <-time.After(time.Second):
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
	extra := 3
	for range defaultErrorBuffer + extra {
		fb.pushErr(t, backendErr)
	}
	path := filepath.Join(base, "a.go")
	fb.push(t, Create, path, false)
	if ev := waitEvent(t, w, time.Second); ev.Path != path {
		t.Fatalf("event = %+v", ev)
	}
	for range defaultErrorBuffer {
		if err := <-w.Errors(); !errors.Is(err, backendErr) {
			t.Fatalf("error = %v, want %v", err, backendErr)
		}
	}
	var dropped uint64
	for dropped < uint64(extra) {
		fb.push(t, Create, path, false)
		waitEvent(t, w, time.Second)
		select {
		case err := <-w.Errors():
			var de *DroppedErrorsError
			if !errors.As(err, &de) {
				t.Fatalf("error = %v, want *DroppedErrorsError", err)
			}
			dropped += de.Count
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for dropped error report, have %d of %d", dropped, extra)
		}
	}
	if dropped != uint64(extra) {
		t.Fatalf("dropped = %d, want %d", dropped, extra)
	}
}

func TestWatcherRollbackRestoresRetainedPrune(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	for _, name := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(base, name), 0o755); err != nil {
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
