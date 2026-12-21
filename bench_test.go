package fsd

import (
	"path/filepath"
	"testing"
)

func BenchmarkMatcherAbs(b *testing.B) {
	m, err := compileFilterPatterns([]string{"**/*.{go,md}"}, "/base")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !m[0].match("/base/src/pkg/file.go") {
			b.Fatal("no match")
		}
	}
}

func BenchmarkWatchSpecMatch(b *testing.B) {
	spec, err := makeWatchSpec("/base", []string{"**/*.go"})
	if err != nil {
		b.Fatal(err)
	}
	path := "/base/src/pkg/file.go"
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !spec.match(path) {
			b.Fatal("no match")
		}
	}
}

func BenchmarkTranslate(b *testing.B) {
	base := b.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(b, base, fb, WithPaths("**/*.go"))
	raw := rawEvent{path: filepath.Join(base, "src", "pkg", "file.go"), kind: Create}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, ok := w.translate(raw); !ok {
			b.Fatal("event filtered")
		}
	}
}

func BenchmarkPumpEvent(b *testing.B) {
	base := b.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(b, base, fb, WithPaths("**/*.go"))
	raw := rawEvent{path: filepath.Join(base, "src", "pkg", "file.go"), kind: Create}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		fb.eventsCh <- raw
		ev := <-w.Events()
		if ev.Path != raw.path {
			b.Fatal("wrong path")
		}
	}
}
