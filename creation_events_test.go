//go:build !fsd_poll && (linux || windows)

package fsd

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestEveryChangeToADirectoryBeingAdoptedIsReportedInOrder(t *testing.T) {
	const asked = entryKinds | renameKinds
	remove := func(t *testing.T, path string) {
		t.Helper()
		if err := os.RemoveAll(path); err != nil {
			t.Error(err)
		}
	}
	rename := func(t *testing.T, from, to string) {
		t.Helper()
		if err := os.Rename(from, to); err != nil {
			t.Error(err)
		}
	}
	create := func(t *testing.T, path string) {
		t.Helper()
		makeTree(t, filepath.Dir(path), nil, []string{filepath.Base(path)})
	}
	for _, tc := range []struct {
		name   string
		kinds  kindSet
		change func(t *testing.T, dir string)
		want   map[string][]EventKind
	}{
		{
			name:   "file created",
			kinds:  entryKinds,
			change: func(t *testing.T, dir string) { t.Helper(); create(t, filepath.Join(dir, "f")) },
			want:   map[string][]EventKind{"f": {Create}, "old": {Create}},
		},
		{
			name:  "file created, deleted and created again",
			kinds: entryKinds,
			change: func(t *testing.T, dir string) {
				t.Helper()
				file := filepath.Join(dir, "f")
				create(t, file)
				remove(t, file)
				create(t, file)
			},
			want: map[string][]EventKind{"f": {Create, Delete, Create}},
		},
		{
			name:  "file that came along deleted and created again",
			kinds: entryKinds,
			change: func(t *testing.T, dir string) {
				t.Helper()
				file := filepath.Join(dir, "old")
				remove(t, file)
				create(t, file)
			},
			want: map[string][]EventKind{"old": {Create, Delete, Create}},
		},
		{
			name:  "file renamed into place",
			kinds: asked,
			change: func(t *testing.T, dir string) {
				t.Helper()
				create(t, filepath.Join(dir, "f.tmp"))
				rename(t, filepath.Join(dir, "f.tmp"), filepath.Join(dir, "f"))
			},
			want: map[string][]EventKind{"f.tmp": {Create, MoveOut}, "f": {MoveIn}},
		},
		{
			name:  "file renamed into place with only move-in asked for",
			kinds: 1 << MoveIn,
			change: func(t *testing.T, dir string) {
				t.Helper()
				create(t, filepath.Join(dir, "f.tmp"))
				rename(t, filepath.Join(dir, "f.tmp"), filepath.Join(dir, "f"))
			},
			want: map[string][]EventKind{"f": {MoveIn}},
		},
		{
			name:  "directory created with contents",
			kinds: entryKinds,
			change: func(t *testing.T, dir string) {
				t.Helper()
				makeTree(t, dir, []string{"d/e"}, []string{"d/f", "d/e/g"})
			},
			want: map[string][]EventKind{"d": {Create}, "d/e": {Create}, "d/f": {Create}, "d/e/g": {Create}},
		},
		{
			name:  "directory deleted and created again with other contents",
			kinds: entryKinds,
			change: func(t *testing.T, dir string) {
				t.Helper()
				makeTree(t, dir, []string{"d"}, nil)
				remove(t, filepath.Join(dir, "d"))
				makeTree(t, dir, []string{"d/e"}, []string{"d/f", "d/e/g"})
			},
			want: map[string][]EventKind{"d": {Create, Delete, Create}, "d/e": {Create}, "d/f": {Create}, "d/e/g": {Create}},
		},
		{
			name:  "directory renamed and added to",
			kinds: asked,
			change: func(t *testing.T, dir string) {
				t.Helper()
				rename(t, filepath.Join(dir, "sub"), filepath.Join(dir, "moved"))
				makeTree(t, dir, []string{"moved/d"}, []string{"moved/d/f"})
			},
			want: map[string][]EventKind{"sub": {MoveOut}, "moved": {MoveIn}, "moved/d": {Create}, "moved/d/f": {Create}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir, events := adoptWhileChanging(t, tc.kinds, func(dir string) { tc.change(t, dir) })
			got := make(map[string][]EventKind)
			known := map[string]bool{dir: true}
			for _, ev := range events {
				rel, below := relUnder(dir, ev.Path, pathSep)
				if !below || rel == "" {
					continue
				}
				if tc.kinds.has(Create) && !known[filepath.Dir(ev.Path)] {
					t.Errorf("%s of %s was reported before its directory was", ev.Kind, ev.Path)
				}
				known[ev.Path] = true
				got[filepath.ToSlash(rel)] = append(got[filepath.ToSlash(rel)], ev.Kind)
			}
			for name, want := range tc.want {
				if !slices.Equal(got[name], want) {
					t.Errorf("%s was reported as %v, want %v", name, got[name], want)
				}
			}
		})
	}
}

func TestAWatchedDirectoryMovedIntoANewOneIsReportedOnce(t *testing.T) {
	root := t.TempDir()
	makeTree(t, root, []string{"from/moved"}, nil)
	w, err := New(WithFlushOnly(), WithKinds(entryKinds.list()...), WithPaths(Literal(root)+"/**"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	makeTree(t, root, []string{"to"}, []string{"from/moved/f"})
	if err := os.Rename(filepath.Join(root, "from", "moved"), filepath.Join(root, "to", "moved")); err != nil {
		t.Fatal(err)
	}
	got := make(map[string][]EventKind)
	for _, ev := range flushedEvents(t, w) {
		got[ev.Path] = append(got[ev.Path], ev.Kind)
	}
	for name, want := range map[string][]EventKind{
		"from/moved/f": {Create},
		"from/moved":   {Delete},
		"to":           {Create},
		"to/moved":     {Create},
		"to/moved/f":   {Create},
	} {
		if path := filepath.Join(root, filepath.FromSlash(name)); !slices.Equal(got[path], want) {
			t.Errorf("%s was reported as %v, want %v", path, got[path], want)
		}
	}
}
