package fsd

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const (
	testEventTimeout = 5 * time.Second
	testSettleTime   = 60 * time.Millisecond
	testQuietTime    = 200 * time.Millisecond
	testDebounce     = 80 * time.Millisecond
	testDirPerm      = 0o755
	testFilePerm     = 0o644
)

type everyChange struct{}

func (everyChange) kinds() kindSet                       { return defaultKinds }
func (everyChange) watchesChildren(string) bool          { return true }
func (everyChange) eachLiteralFile(string, func(string)) {}
func (everyChange) watchesFile(string) bool              { return false }
func (everyChange) accepts(EventKind, string) bool       { return true }
func (everyChange) acceptsFile(string) bool              { return true }
func (everyChange) flushOnly() bool                      { return false }

func waitForEvent(t *testing.T, w *Watcher, timeout time.Duration, want func(Event) bool) Event {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case ev, ok := <-w.Events():
			if !ok {
				t.Fatal("events channel closed")
			}
			if want(ev) {
				return ev
			}
		case err, ok := <-w.Errors():
			if ok {
				t.Fatalf("watcher error: %v", err)
			}
		case <-deadline.C:
			t.Fatal("timed out waiting for event")
		}
	}
}

func drainEvents(w *Watcher, wait time.Duration) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		select {
		case <-w.Events():
		case <-timer.C:
			return
		}
	}
}

func assertNoWatcherEvents(t *testing.T, w *Watcher, wait time.Duration) {
	t.Helper()
	select {
	case ev := <-w.Events():
		t.Fatalf("unexpected event: %+v", ev)
	case err := <-w.Errors():
		t.Fatalf("unexpected error: %v", err)
	case <-time.After(wait):
	}
}

func TestBackendWatchLifecycle(t *testing.T) {
	dir := t.TempDir()
	w, err := New(WithBaseDir(dir), WithPaths("**/*.go"), WithExclude("**/vendor/**"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	sub := filepath.Join(dir, "sub")
	if err := os.MkdirAll(sub, testDirPerm); err != nil {
		t.Fatal(err)
	}
	a := filepath.Join(sub, "a.go")
	if err := os.WriteFile(a, []byte("one"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == a && !ev.IsDir
	})

	drainEvents(w, testSettleTime)
	if err := os.WriteFile(a, []byte("two"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Modify && ev.Path == a
	})

	drainEvents(w, testSettleTime)
	b := filepath.Join(sub, "b.go")
	if err := os.Rename(a, b); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Delete && ev.Path == a
	})
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == b
	})

	drainEvents(w, testSettleTime)
	if err := os.WriteFile(filepath.Join(sub, "c.txt"), []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	vendor := filepath.Join(dir, "vendor")
	if err := os.MkdirAll(vendor, testDirPerm); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vendor, "v.go"), []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	assertNoWatcherEvents(t, w, testQuietTime)

	if err := os.Remove(b); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Delete && ev.Path == b
	})

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-w.Events():
		if ok {
			t.Fatal("events channel should be closed after Close")
		}
	case <-time.After(testEventTimeout):
		t.Fatal("events channel not closed")
	}
	if err := w.Add("**/*.go"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Add after Close = %v, want ErrClosed", err)
	}
}

func TestBackendLiteralFileAndMissingPath(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(file, []byte("a"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithBaseDir(dir), WithPaths(file))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := os.WriteFile(file, []byte("b"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	changed := time.Now().Add(time.Hour)
	if err := os.Chtimes(file, changed, changed); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Modify && ev.Path == file
	})
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Delete && ev.Path == file
	})
	if err := os.WriteFile(file, []byte("c"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == file
	})

	missingDir := filepath.Join(dir, "newdir")
	w2, err := New(WithBaseDir(dir), WithPaths(missingDir))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w2.Close() }()
	if err := os.Mkdir(missingDir, testDirPerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w2, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == missingDir && ev.IsDir
	})
	child := filepath.Join(missingDir, "child.txt")
	if err := os.WriteFile(child, []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w2, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == child
	})
}

func TestBackendWatchNewSubfolders(t *testing.T) {
	dir := t.TempDir()
	w, err := New(WithBaseDir(dir), WithPaths(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	sub := filepath.Join(dir, "a", "b")
	if err := os.MkdirAll(sub, testDirPerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == filepath.Join(dir, "a") && ev.IsDir
	})
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == sub && ev.IsDir
	})
	file := filepath.Join(sub, "deep.txt")
	if err := os.WriteFile(file, []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == file && !ev.IsDir
	})
	if err := os.RemoveAll(filepath.Join(dir, "a")); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Delete && ev.Path == file
	})
}

func TestBackendMovedInTree(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	sub := filepath.Join(outside, "sub")
	if err := os.MkdirAll(sub, testDirPerm); err != nil {
		t.Fatal(err)
	}
	rootFile := filepath.Join(outside, "a.txt")
	nestedFile := filepath.Join(sub, "b.txt")
	for _, path := range []string{rootFile, nestedFile} {
		if err := os.WriteFile(path, []byte("x"), testFilePerm); err != nil {
			t.Fatal(err)
		}
	}
	w, err := New(WithBaseDir(dir), WithPaths(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	moved := filepath.Join(dir, "moved")
	if err := os.Rename(outside, moved); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == moved && ev.IsDir
	})
	want := map[string]bool{
		filepath.Join(moved, "a.txt"):        false,
		filepath.Join(moved, "sub", "b.txt"): false,
	}
	deadline := time.NewTimer(testEventTimeout)
	defer deadline.Stop()
	for len(want) > 0 {
		select {
		case ev := <-w.Events():
			if ev.Kind != Create {
				continue
			}
			if isDir, ok := want[ev.Path]; ok && isDir == ev.IsDir {
				delete(want, ev.Path)
			}
		case err := <-w.Errors():
			t.Fatalf("watcher error: %v", err)
		case <-deadline.C:
			t.Fatalf("timed out waiting for moved tree events, missing %v", want)
		}
	}
	movedNested := filepath.Join(moved, "sub", "b.txt")
	if err := os.WriteFile(movedNested, []byte("y"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Modify && ev.Path == movedNested
	})
}

func TestBackendInitialAndDebounce(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.go"), []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithBaseDir(dir), WithPaths("**/*.go"), WithInitialEvents())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	ev := waitForEvent(t, w, testEventTimeout, func(Event) bool { return true })
	if ev.Kind != Create || ev.Path != filepath.Join(dir, "a.go") {
		t.Fatalf("initial event = %+v", ev)
	}

	wd, err := New(WithBaseDir(dir), WithPaths("**/*.go"), WithDebounce(testDebounce))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wd.Close() }()
	file := filepath.Join(dir, "burst.go")
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("2"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("3"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, wd, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == file
	})
	quiet := time.After(testQuietTime)
	for {
		select {
		case ev := <-wd.Events():
			if ev.Kind == Create && ev.Path == file {
				t.Fatalf("burst produced a second create: %+v", ev)
			}
		case err := <-wd.Errors():
			t.Fatalf("watcher error: %v", err)
		case <-quiet:
			return
		}
	}
}
