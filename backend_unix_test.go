//go:build !fsd_poll && (linux || freebsd || openbsd || netbsd || dragonfly)

package fsd

import (
	"maps"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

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
