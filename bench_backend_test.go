package fsd

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

const (
	benchTreeDirs   = 400
	benchTreeFiles  = 10
	benchTreeFanout = 20
)

func BenchmarkBackendWatchTree(b *testing.B) {
	root := b.TempDir()
	for d := range benchTreeDirs {
		dir := filepath.Join(root, strconv.Itoa(d%benchTreeFanout), strconv.Itoa(d))
		if err := os.MkdirAll(dir, testDirPerm); err != nil {
			b.Fatal(err)
		}
		for f := range benchTreeFiles {
			if err := os.WriteFile(filepath.Join(dir, strconv.Itoa(f)), nil, testFilePerm); err != nil {
				b.Fatal(err)
			}
		}
	}
	noPrune := func(string) bool { return false }
	b.ReportAllocs()
	for b.Loop() {
		be, err := newBackend(everyChange{})
		if err != nil {
			b.Fatal(err)
		}
		if err := be.watch([]watchRoot{{path: root, subtree: true}}, noPrune); err != nil {
			b.Fatal(err)
		}
		_ = be.close()
	}
}
