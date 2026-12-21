//go:build linux

package fsd

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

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

func TestLinuxWatchLifecycle(t *testing.T) {
	dir := t.TempDir()
	w, err := New(WithBaseDir(dir), WithPaths("**/*.go"), WithExclude("**/vendor/**"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	sub := filepath.Join(dir, "sub")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	a := filepath.Join(sub, "a.go")
	if err := os.WriteFile(a, []byte("one"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == a && !ev.IsDir
	})

	drainEvents(w, 60*time.Millisecond)
	if err := os.WriteFile(a, []byte("two"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Modify && ev.Path == a
	})

	drainEvents(w, 60*time.Millisecond)
	b := filepath.Join(sub, "b.go")
	if err := os.Rename(a, b); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Delete && ev.Path == a
	})
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == b
	})

	drainEvents(w, 60*time.Millisecond)
	if err := os.WriteFile(filepath.Join(sub, "c.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	vendor := filepath.Join(dir, "vendor")
	if err := os.MkdirAll(vendor, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vendor, "v.go"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	assertNoWatcherEvents(t, w, 200*time.Millisecond)

	if err := os.Remove(b); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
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
	case <-time.After(time.Second):
		t.Fatal("events channel not closed")
	}
	if err := w.Add("**/*.go"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Add after Close = %v, want ErrClosed", err)
	}
}

func TestLinuxLiteralFileAndMissingPath(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(file, []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithBaseDir(dir), WithPaths(file))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := os.WriteFile(file, []byte("b"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Modify && ev.Path == file
	})
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Delete && ev.Path == file
	})
	if err := os.WriteFile(file, []byte("c"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == file
	})

	missingDir := filepath.Join(dir, "newdir")
	w2, err := New(WithBaseDir(dir), WithPaths(missingDir))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w2.Close() }()
	if err := os.Mkdir(missingDir, 0o755); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w2, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == missingDir && ev.IsDir
	})
	child := filepath.Join(missingDir, "child.txt")
	if err := os.WriteFile(child, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w2, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == child
	})
}

func TestLinuxWatchNewSubfolders(t *testing.T) {
	dir := t.TempDir()
	w, err := New(WithBaseDir(dir), WithPaths(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	sub := filepath.Join(dir, "a", "b")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == filepath.Join(dir, "a") && ev.IsDir
	})
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == sub && ev.IsDir
	})
	file := filepath.Join(sub, "deep.txt")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == file && !ev.IsDir
	})
	if err := os.RemoveAll(filepath.Join(dir, "a")); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Delete && ev.Path == file
	})
}

func TestLinuxPrunedDirectoryNotWatched(t *testing.T) {
	dir := t.TempDir()
	b, err := newBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.close() }()
	prune := func(path string) bool { return filepath.Base(path) == "vendor" }
	if err := b.watch(dir, prune); err != nil {
		t.Fatal(err)
	}
	vendor := filepath.Join(dir, "vendor")
	if err := os.MkdirAll(filepath.Join(vendor, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case ev := <-b.events():
			if ev.path == vendor {
				b.(*inotifyBackend).mu.Lock()
				_, watched := b.(*inotifyBackend).pathToWd[vendor]
				_, nestedWatched := b.(*inotifyBackend).pathToWd[filepath.Join(vendor, "nested")]
				b.(*inotifyBackend).mu.Unlock()
				if watched || nestedWatched {
					t.Fatal("pruned directory was watched")
				}
				return
			}
		case <-deadline.C:
			t.Fatal("timed out waiting for vendor event")
		}
	}
}

func TestLinuxMovedInTree(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	sub := filepath.Join(outside, "sub")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	rootFile := filepath.Join(outside, "a.txt")
	nestedFile := filepath.Join(sub, "b.txt")
	for _, path := range []string{rootFile, nestedFile} {
		if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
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
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == moved && ev.IsDir
	})
	want := map[string]bool{
		filepath.Join(moved, "a.txt"):        false,
		filepath.Join(moved, "sub", "b.txt"): false,
	}
	deadline := time.NewTimer(2 * time.Second)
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
	if err := os.WriteFile(movedNested, []byte("y"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Modify && ev.Path == movedNested
	})
}

func TestLinuxInitialAndDebounce(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.go"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithBaseDir(dir), WithPaths("**/*.go"), WithInitialEvents())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	ev := waitForEvent(t, w, 2*time.Second, func(Event) bool { return true })
	if ev.Kind != Create || ev.Path != filepath.Join(dir, "a.go") {
		t.Fatalf("initial event = %+v", ev)
	}

	wd, err := New(WithBaseDir(dir), WithPaths("**/*.go"), WithDebounce(80*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wd.Close() }()
	file := filepath.Join(dir, "burst.go")
	if err := os.WriteFile(file, []byte("1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("2"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("3"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, wd, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Create && ev.Path == file
	})
	waitForEvent(t, wd, 2*time.Second, func(ev Event) bool {
		return ev.Kind == Modify && ev.Path == file
	})
}
