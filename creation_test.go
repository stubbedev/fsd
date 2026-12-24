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

func watchWithPruneHook(t *testing.T, kinds kindSet, hook func(dir string)) *Watcher {
	t.Helper()
	w, err := New(WithFlushOnly(), WithKinds(kinds.list()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	w.pruneFn = func(dir string) bool {
		hook(dir)
		return w.prune(dir)
	}
	return w
}

func flushedEvents(t *testing.T, w *Watcher) []Event {
	t.Helper()
	var events []Event
	for range 2 {
		if err := w.Flush(func(ev Event) { events = append(events, ev) }); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-w.Errors():
		t.Fatal(err)
	default:
	}
	return events
}

func flushedCreates(t *testing.T, w *Watcher) map[string]int {
	t.Helper()
	creates := make(map[string]int)
	for _, ev := range flushedEvents(t, w) {
		if ev.Kind == Create {
			creates[ev.Path]++
		}
	}
	return creates
}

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

func TestContentsOfANewDirectoryAreCreatedOnce(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pattern string
		dirs    []string
		files   []string
		arrive  func(t *testing.T, staging, root string, dirs, files []string)
		want    []string
	}{
		{
			name:    "built in place",
			pattern: "/**",
			dirs:    []string{"tree/sub/leaf"},
			files:   []string{"tree/a", "tree/sub/b", "tree/sub/leaf/c"},
			arrive: func(t *testing.T, _, root string, dirs, files []string) {
				t.Helper()
				makeTree(t, root, dirs, files)
			},
			want: []string{"tree", "tree/a", "tree/sub", "tree/sub/b", "tree/sub/leaf", "tree/sub/leaf/c"},
		},
		{
			name:    "moved in and added to",
			pattern: "/**",
			dirs:    []string{"tree/sub"},
			files:   []string{"tree/a", "tree/sub/b"},
			arrive: func(t *testing.T, staging, root string, dirs, files []string) {
				t.Helper()
				makeTree(t, staging, dirs, files)
				if err := os.Rename(filepath.Join(staging, "tree"), filepath.Join(root, "tree")); err != nil {
					t.Fatal(err)
				}
				makeTree(t, root, []string{"tree/sub/new"}, []string{"tree/c", "tree/sub/d", "tree/sub/new/e"})
			},
			want: []string{"tree", "tree/a", "tree/c", "tree/sub", "tree/sub/b", "tree/sub/d", "tree/sub/new", "tree/sub/new/e"},
		},
		{
			name:    "moved in with a directory no pattern reaches below",
			pattern: "/*/*",
			dirs:    []string{"tree/sub"},
			files:   []string{"tree/a", "tree/sub/b"},
			arrive: func(t *testing.T, staging, root string, dirs, files []string) {
				t.Helper()
				makeTree(t, staging, dirs, files)
				if err := os.Rename(filepath.Join(staging, "tree"), filepath.Join(root, "tree")); err != nil {
					t.Fatal(err)
				}
			},
			want: []string{"tree/a", "tree/sub"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root, staging := t.TempDir(), t.TempDir()
			w, err := New(WithFlushOnly(), WithPaths(Literal(root)+tc.pattern))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = w.Close() }()
			tc.arrive(t, staging, root, tc.dirs, tc.files)
			want := make(map[string]int, len(tc.want))
			for _, path := range tc.want {
				want[filepath.Join(root, filepath.FromSlash(path))] = 1
			}
			if got := flushedCreates(t, w); !maps.Equal(got, want) {
				t.Fatalf("creations were %v, want %v", got, want)
			}
		})
	}
}

func adoptWhileChanging(t *testing.T, kinds kindSet, change func(dir string)) (changed string, events []Event) {
	t.Helper()
	root, staging := t.TempDir(), t.TempDir()
	makeTree(t, staging, []string{"tree/a/sub", "tree/b/sub"}, []string{"tree/a/old", "tree/b/old"})
	tree := filepath.Join(root, "tree")
	unlisted := map[string]string{
		filepath.Join(tree, "a", "sub"): filepath.Join(tree, "b"),
		filepath.Join(tree, "b", "sub"): filepath.Join(tree, "a"),
	}
	w := watchWithPruneHook(t, kinds, func(dir string) {
		other, listing := unlisted[dir]
		if !listing || changed != "" {
			return
		}
		changed = other
		change(other)
	})
	if err := w.Add(Literal(root) + "/**"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(staging, "tree"), tree); err != nil {
		t.Fatal(err)
	}
	events = flushedEvents(t, w)
	if changed == "" {
		t.Fatal("the walk never listed the new directories")
	}
	return changed, events
}

func TestFileCreatedBetweenRegistrationAndListingIsReportedOnce(t *testing.T) {
	dir, events := adoptWhileChanging(t, defaultKinds, func(dir string) {
		makeTree(t, dir, []string{"new"}, []string{"late", "new/later"})
	})
	creates := make(map[string]int)
	for _, ev := range events {
		if ev.Kind == Create {
			creates[ev.Path]++
		}
	}
	for _, name := range []string{"late", "new", "new/later", "old", "sub"} {
		if path := filepath.Join(dir, filepath.FromSlash(name)); creates[path] != 1 {
			t.Errorf("%s was reported created %d times, want once", path, creates[path])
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
