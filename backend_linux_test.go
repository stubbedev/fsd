//go:build linux && !fsd_poll

package fsd

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLinuxPrunedDirectoryNotWatched(t *testing.T) {
	dir := t.TempDir()
	b, err := newBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.close() }()
	prune := func(path string) bool { return filepath.Base(path) == "vendor" }
	if err := b.watch(watchRoot{path: dir, subtree: true}, prune); err != nil {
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
	be, err := newBackend()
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
	if err := b.watch(watchRoot{path: dir, subtree: true}, func(string) bool { return false }); err != nil {
		t.Fatal(err)
	}
	if !watched(vendor) || !watched(nested) {
		t.Fatal("vendor tree not watched before narrowing")
	}
	if err := b.watch(watchRoot{path: dir, subtree: true}, func(path string) bool { return path == vendor }); err != nil {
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
