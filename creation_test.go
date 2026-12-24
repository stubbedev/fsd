//go:build !darwin

package fsd

import (
	"iter"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func makeTree(t *testing.T, root string, dirs, files []string) {
	t.Helper()
	for _, dir := range dirs {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(dir)), testDirPerm); err != nil {
			t.Error(err)
		}
	}
	for _, file := range files {
		if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(file)), nil, testFilePerm); err != nil {
			t.Error(err)
		}
	}
}

func TestFileCreatedDuringTheInitialScanIsReportedOnce(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	makeTree(t, base, []string{"a/sub", "b/sub"}, []string{"a/old", "b/old", "gone"})
	unscanned := map[string]string{
		filepath.Join(base, "a", "sub"): filepath.Join(base, "b"),
		filepath.Join(base, "b", "sub"): filepath.Join(base, "a"),
	}
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithInitialEvents())
	changed := make(chan string, 1)
	var late string
	w.pruneFn = func(dir string) bool {
		if other, scanning := unscanned[dir]; scanning && late == "" {
			late = filepath.Join(other, "late")
			makeTree(t, other, nil, []string{"late"})
			fb.push(t, Create, late, false)
			fb.push(t, Modify, filepath.Join(other, "old"), false)
			fb.push(t, Delete, filepath.Join(base, "gone"), false)
			fb.push(t, MoveOut, filepath.Dir(dir), true)
			changed <- late
		}
		return w.prune(dir)
	}
	if err := w.Add("**"); err != nil {
		t.Fatal(err)
	}
	created := <-changed
	kept := filepath.Dir(created)
	creates := make(map[string]int)
	for ev := range eventsUntilQuiet(w, fakeQuietTime) {
		if ev.Kind == Create {
			creates[ev.Path]++
		}
	}
	want := map[string]int{
		kept:                       1,
		filepath.Join(kept, "sub"): 1,
		filepath.Join(kept, "old"): 1,
		created:                    1,
	}
	if !maps.Equal(creates, want) {
		t.Fatalf("creations were %v, want %v", creates, want)
	}
}

func eventsUntilQuiet(w *Watcher, quiet time.Duration) iter.Seq[Event] {
	return func(yield func(Event) bool) {
		for {
			select {
			case ev := <-w.Events():
				if !yield(ev) {
					return
				}
			case <-time.After(quiet):
				return
			}
		}
	}
}
