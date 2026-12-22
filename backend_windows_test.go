//go:build windows && !fsd_poll

package fsd

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"
)

func shortPath(t *testing.T, path string) string {
	t.Helper()
	long, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]uint16, windows.MAX_LONG_PATH)
	n, err := windows.GetShortPathName(long, &buf[0], windows.MAX_LONG_PATH)
	if err != nil {
		t.Fatal(err)
	}
	return windows.UTF16ToString(buf[:n])
}

func TestWindowsAPatternThroughAShortNameIsSeenNextToItsAncestor(t *testing.T) {
	base := t.TempDir()
	long := filepath.Join(base, "a directory with a long name")
	if err := os.Mkdir(long, testDirPerm); err != nil {
		t.Fatal(err)
	}
	short := filepath.Join(base, filepath.Base(shortPath(t, long)))
	if samePath(short, long) {
		t.Skip("the volume does not generate short names")
	}
	w, err := New(WithPaths(Literal(base)+"/**", Literal(short)+"/*"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := os.WriteFile(filepath.Join(long, "f"), []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(short, "f")
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, want) })
}
