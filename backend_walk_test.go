//go:build unix && !darwin

package fsd

import (
	"os"
	"path/filepath"
	"testing"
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

func flushedCreates(t *testing.T, w *Watcher) map[string]int {
	t.Helper()
	creates := make(map[string]int)
	for range 2 {
		if err := w.Flush(func(ev Event) {
			if ev.Kind == Create {
				creates[ev.Path]++
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
	return creates
}

func TestFileCreatedAfterItsDirectoryWasListedIsReported(t *testing.T) {
	for _, tc := range []struct {
		name    string
		kinds   kindSet
		watched func(root, tree string) []string
		arrives bool
	}{
		{
			name:    "initial walk",
			kinds:   defaultKinds,
			watched: func(root, _ string) []string { return []string{Literal(root) + "/**"} },
		},
		{
			name:    "directory renamed into the tree",
			kinds:   defaultKinds,
			watched: func(root, _ string) []string { return []string{Literal(root) + "/**"} },
			arrives: true,
		},
		{
			name:  "pattern widened to the whole tree",
			kinds: defaultKinds,
			watched: func(root, _ string) []string {
				return []string{Literal(root) + "/*", Literal(root) + "/**"}
			},
		},
		{
			name:  "pattern added below a pruned directory",
			kinds: defaultKinds,
			watched: func(root, tree string) []string {
				return []string{Literal(root) + "/*", Literal(tree) + "/**"}
			},
		},
		{
			name:  "pattern added below a pruned directory watched for attributes",
			kinds: defaultKinds | 1<<Attrib,
			watched: func(root, tree string) []string {
				return []string{Literal(root) + "/*", Literal(tree) + "/**"}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root, staging := t.TempDir(), t.TempDir()
			tree := filepath.Join(root, "tree")
			built := tree
			if tc.arrives {
				built = filepath.Join(staging, "tree")
			}
			if err := os.MkdirAll(filepath.Join(built, "sub", "leaf"), testDirPerm); err != nil {
				t.Fatal(err)
			}
			late := filepath.Join(tree, "late")
			created := false
			w := watchWithPruneHook(t, tc.kinds, func(dir string) {
				if created || dir != filepath.Join(tree, "sub", "leaf") {
					return
				}
				created = true
				if err := os.WriteFile(late, nil, testFilePerm); err != nil {
					t.Error(err)
				}
			})
			for _, pattern := range tc.watched(root, tree) {
				if err := w.Add(pattern); err != nil {
					t.Fatal(err)
				}
			}
			if tc.arrives {
				if err := os.Rename(built, tree); err != nil {
					t.Fatal(err)
				}
			}
			creates := flushedCreates(t, w)[late]
			if !created {
				t.Fatal("the walk never reached the leaf directory")
			}
			if creates != 1 {
				t.Fatalf("%s was reported created %d times, want once", late, creates)
			}
		})
	}
}
