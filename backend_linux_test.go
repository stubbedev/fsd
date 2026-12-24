//go:build linux && !fsd_poll

package fsd

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestLinuxPrunedDirectoryNotWatched(t *testing.T) {
	dir := t.TempDir()
	b, err := newBackend(everyChange{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.close() }()
	prune := func(path string) bool { return filepath.Base(path) == "vendor" }
	if err := b.watch([]watchRoot{{path: dir, subtree: true}}, prune); err != nil {
		t.Fatal(err)
	}
	vendor := filepath.Join(dir, "vendor")
	if err := os.MkdirAll(filepath.Join(vendor, "nested"), testDirPerm); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(testEventTimeout)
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

func TestLinuxNarrowedPruneDropsWatches(t *testing.T) {
	dir := t.TempDir()
	vendor := filepath.Join(dir, "vendor")
	nested := filepath.Join(vendor, "nested")
	if err := os.MkdirAll(nested, testDirPerm); err != nil {
		t.Fatal(err)
	}
	be, err := newBackend(everyChange{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = be.close() }()
	b := be.(*inotifyBackend)
	watched := func(path string) bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		_, ok := b.pathToWd[path]
		return ok
	}
	if err := b.watch([]watchRoot{{path: dir, subtree: true}}, func(string) bool { return false }); err != nil {
		t.Fatal(err)
	}
	if !watched(vendor) || !watched(nested) {
		t.Fatal("vendor tree not watched before narrowing")
	}
	if err := b.watch([]watchRoot{{path: dir, subtree: true}}, func(path string) bool { return path == vendor }); err != nil {
		t.Fatal(err)
	}
	if watched(vendor) || watched(nested) {
		t.Fatal("narrowed prune left vendor tree watched")
	}
	if !watched(dir) {
		t.Fatal("root lost its watch")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.pathToWd) != len(b.wdToPath) {
		t.Fatalf("watch maps out of sync: %d paths, %d descriptors", len(b.pathToWd), len(b.wdToPath))
	}
}

func inotifyOf(t *testing.T, w *Watcher) *inotifyBackend {
	t.Helper()
	b, ok := w.be.(*inotifyBackend)
	if !ok {
		t.Fatalf("backend is %T", w.be)
	}
	return b
}

func watchOf(b *inotifyBackend, path string) (inotifyWatch, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	w, ok := b.pathToWd[path]
	return w, ok
}

func TestLinuxLiteralFilesAreWatchedByInode(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "a.nix")
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithPaths(Literal(file)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	b := inotifyOf(t, w)
	if dw, _ := watchOf(b, dir); dw.mask&unix.IN_MODIFY != 0 {
		t.Fatal("a directory holding only a literal file asks for every write in it")
	}
	if fw, ok := watchOf(b, file); !ok || !fw.file {
		t.Fatal("the literal file has no watch of its own")
	}
	if err := w.Add(Literal(dir) + "/*"); err != nil {
		t.Fatal(err)
	}
	if dw, _ := watchOf(b, dir); dw.mask&unix.IN_MODIFY == 0 {
		t.Fatal("a glob over the directory does not see writes")
	}
	if _, ok := watchOf(b, file); ok {
		t.Fatal("the file watch was kept next to a directory that reports writes")
	}
}

func TestLinuxWithoutModifyNoDirectoryAsksForWrites(t *testing.T) {
	dir := t.TempDir()
	w, err := New(WithKinds(Create, Delete), WithPaths(Literal(dir)+"/*"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if dw, _ := watchOf(inotifyOf(t, w), dir); dw.mask&unix.IN_MODIFY != 0 {
		t.Fatal("a watcher that drops modify events asks the kernel for them")
	}
}

func TestLinuxAMissingLiteralPathWatchesOnlyWhatItBecomes(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "later.nix")
	sub := filepath.Join(dir, "later")
	w, err := New(WithPaths(Literal(file), Literal(sub)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	b := inotifyOf(t, w)
	if dw, _ := watchOf(b, dir); dw.mask&unix.IN_MODIFY != 0 {
		t.Fatal("a directory awaiting a literal path asks for every write in it")
	}
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(sub, testDirPerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, sub) })
	drainEvents(w, testSettleTime)
	if err := w.Add(Literal(filepath.Join(dir, "other"))); err != nil {
		t.Fatal(err)
	}
	if fw, ok := watchOf(b, file); !ok || !fw.file {
		t.Fatal("the created literal file has no watch of its own")
	}
	sw, ok := watchOf(b, sub)
	if !ok || sw.file || sw.mask&unix.IN_ONLYDIR == 0 {
		t.Fatalf("the created literal directory is watched as %+v, want a directory watch", sw)
	}
}

func overflowed() []byte {
	event := make([]byte, inotifyEventHdrSize)
	unknown := int32(-1)
	binary.NativeEndian.PutUint32(event, uint32(unknown))
	binary.NativeEndian.PutUint32(event[inotifyUint32Size:], unix.IN_Q_OVERFLOW)
	return event
}

func TestLinuxAnOverflowRearmsDirectoriesReplacedMeanwhile(t *testing.T) {
	tests := []struct {
		name   string
		change func(sub, moved string) (string, error)
	}{
		{name: "recreated", change: func(sub, _ string) (string, error) {
			return sub, errors.Join(os.Remove(sub), os.Mkdir(sub, testDirPerm))
		}},
		{name: "renamed", change: func(sub, moved string) (string, error) {
			return moved, os.Rename(sub, moved)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			sub := filepath.Join(dir, "sub")
			if err := os.Mkdir(sub, testDirPerm); err != nil {
				t.Fatal(err)
			}
			w, err := New(WithPaths(Literal(dir)+"/**"), WithFlushOnly())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = w.Close() }()
			b := inotifyOf(t, w)
			now, err := tc.change(sub, filepath.Join(dir, "moved"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := unix.Read(b.fd, b.readBuf); err != nil {
				t.Fatal(err)
			}
			b.process(overflowed())
			file := filepath.Join(now, "f")
			if err := os.WriteFile(file, nil, testFilePerm); err != nil {
				t.Fatal(err)
			}
			found := false
			if err := w.Flush(func(ev Event) { found = found || ev.Kind == Create && ev.Path == file }); err != nil {
				t.Fatal(err)
			}
			if !found {
				t.Fatalf("%s lost its watch across the overflow", now)
			}
		})
	}
}

func TestLinuxKernelMasksFollowKinds(t *testing.T) {
	const access = unix.IN_OPEN | unix.IN_CLOSE_WRITE | unix.IN_CLOSE_NOWRITE
	for _, tc := range []struct {
		name  string
		kinds []EventKind
		file  uint32
	}{
		{name: "default"},
		{name: "default listed", kinds: []EventKind{Create, Modify, Delete}, file: unix.IN_MODIFY},
		{name: "entries only", kinds: []EventKind{Create, Delete}},
		{name: "attrib", kinds: []EventKind{Attrib}, file: unix.IN_ATTRIB},
		{name: "access", kinds: []EventKind{Open, CloseWrite, CloseNoWrite}, file: access},
		{name: "every kind", kinds: everyKind.list(), file: unix.IN_MODIFY | unix.IN_ATTRIB | access},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.kinds == nil {
				tc.file = unix.IN_MODIFY
			}
			globbed, listed := t.TempDir(), t.TempDir()
			file := filepath.Join(listed, "f")
			if err := os.WriteFile(file, nil, testFilePerm); err != nil {
				t.Fatal(err)
			}
			opts := []Option{WithPaths(Literal(globbed)+"/*", Literal(file))}
			if tc.kinds != nil {
				opts = append(opts, WithKinds(tc.kinds...))
			}
			w, err := New(opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = w.Close() }()
			b := inotifyOf(t, w)
			if dw, _ := watchOf(b, globbed); dw.mask != inotifyDirMask|tc.file {
				t.Errorf("globbed directory mask %#x, want %#x", dw.mask, inotifyDirMask|tc.file)
			}
			if dw, _ := watchOf(b, listed); dw.mask != inotifyDirMask {
				t.Errorf("directory of a literal file has mask %#x, want %#x", dw.mask, inotifyDirMask)
			}
			fw, ok := watchOf(b, file)
			if tc.file == 0 {
				if ok {
					t.Errorf("literal file watched with mask %#x though no file kind is wanted", fw.mask)
				}
				return
			}
			if !ok || fw.mask != tc.file {
				t.Errorf("literal file mask %#x (watched %v), want %#x", fw.mask, ok, tc.file)
			}
		})
	}
}
