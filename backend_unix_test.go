//go:build !fsd_poll && (linux || freebsd || openbsd || netbsd || dragonfly)

package fsd

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestPathReplacedBetweenOpeningAndRegistrationIsStillWatched(t *testing.T) {
	remove := func(t *testing.T, path string) {
		t.Helper()
		if err := os.RemoveAll(path); err != nil {
			t.Error(err)
		}
	}
	for _, tc := range []struct {
		name    string
		walked  string
		target  string
		replace func(t *testing.T, target string)
		after   func(t *testing.T, target string)
		changed string
		want    EventKind
	}{
		{
			name: "directory recreated",
			replace: func(t *testing.T, target string) {
				t.Helper()
				remove(t, target)
				makeTree(t, target, []string{"."}, nil)
			},
			after:   func(t *testing.T, target string) { t.Helper(); makeTree(t, target, nil, []string{"late"}) },
			changed: "late",
			want:    Create,
		},
		{
			name: "directory renamed away and recreated",
			replace: func(t *testing.T, target string) {
				t.Helper()
				if err := os.Rename(target, filepath.Join(t.TempDir(), "away")); err != nil {
					t.Error(err)
				}
				makeTree(t, target, []string{"."}, nil)
			},
			after:   func(t *testing.T, target string) { t.Helper(); makeTree(t, target, nil, []string{"late"}) },
			changed: "late",
			want:    Create,
		},
		{
			name:    "directory removed and recreated later",
			replace: remove,
			after:   func(t *testing.T, target string) { t.Helper(); makeTree(t, target, []string{"."}, []string{"late"}) },
			changed: "late",
			want:    Create,
		},
		{
			name:   "file recreated",
			walked: "sub",
			target: "f",
			replace: func(t *testing.T, target string) {
				t.Helper()
				remove(t, target)
				makeTree(t, filepath.Dir(target), nil, []string{filepath.Base(target)})
			},
			after: writeFile,
			want:  Modify,
		},
		{
			name:   "file renamed over",
			walked: "sub",
			target: "f",
			replace: func(t *testing.T, target string) {
				t.Helper()
				makeTree(t, filepath.Dir(target), nil, []string{"f.tmp"})
				if err := os.Rename(target+".tmp", target); err != nil {
					t.Error(err)
				}
			},
			after: writeFile,
			want:  Modify,
		},
		{
			name:    "file removed and recreated later",
			walked:  "sub",
			target:  "f",
			replace: remove,
			after: func(t *testing.T, target string) {
				t.Helper()
				makeTree(t, filepath.Dir(target), nil, []string{filepath.Base(target)})
			},
			want: Create,
		},
	} {
		for _, arrives := range []bool{false, true} {
			name := tc.name + "/initial walk"
			if arrives {
				name = tc.name + "/tree renamed into place"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				root, staging := t.TempDir(), t.TempDir()
				tree := filepath.Join(root, "tree")
				built := root
				if arrives {
					built = staging
				}
				makeTree(t, built, []string{"tree/a/sub", "tree/b/sub"}, []string{"tree/a/f", "tree/b/f"})
				var first, target string
				w := watchWithPruneHook(t, defaultKinds, func(dir string) {
					sibling := filepath.Dir(dir)
					if tc.walked == "" {
						sibling = dir
					} else if filepath.Base(dir) != tc.walked {
						return
					}
					if filepath.Dir(sibling) != tree || first == sibling || target != "" {
						return
					}
					if first == "" {
						first = strings.Clone(sibling)
						return
					}
					target = filepath.Join(first, tc.target)
					tc.replace(t, target)
				})
				if err := w.Add(Literal(root) + "/**"); err != nil {
					t.Fatal(err)
				}
				if arrives {
					if err := os.Rename(filepath.Join(staging, "tree"), tree); err != nil {
						t.Fatal(err)
					}
				}
				if tc.want == Modify {
					flushedEvents(t, w)
				} else if arrives {
					if err := w.Flush(func(Event) {}); err != nil {
						t.Fatal(err)
					}
				}
				if target == "" {
					t.Fatal("the walk never reached the second directory")
				}
				tc.after(t, target)
				changed := filepath.Join(target, tc.changed)
				reported := 0
				for _, ev := range flushedEvents(t, w) {
					if ev.Kind == tc.want && ev.Path == changed {
						reported++
					}
				}
				if reported != 1 {
					t.Fatalf("%s of %s was reported %d times, want once", tc.want, changed, reported)
				}
			})
		}
	}
}

func TestADirectoryRenamedOverAWatchedOneIsWatched(t *testing.T) {
	root, staging := t.TempDir(), t.TempDir()
	makeTree(t, root, []string{"sub"}, nil)
	makeTree(t, staging, []string{"sub/dir"}, []string{"sub/f"})
	w, err := New(WithFlushOnly(), WithPaths(Literal(root)+"/**"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	sub := filepath.Join(root, "sub")
	if err := unix.Rename(filepath.Join(staging, "sub"), sub); err != nil {
		t.Fatal(err)
	}
	creates := flushedCreates(t, w)
	makeTree(t, sub, nil, []string{"late", "dir/late"})
	maps.Copy(creates, flushedCreates(t, w))
	for _, name := range []string{"dir", "f", "late", "dir/late"} {
		if path := filepath.Join(sub, name); creates[path] != 1 {
			t.Errorf("%s was reported created %d times, want once", path, creates[path])
		}
	}
}
