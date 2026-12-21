package fsd

import (
	"path/filepath"
	"strconv"
	"testing"
)

const benchManyPatterns = 10000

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

func BenchmarkMatchAmongManyPatterns(b *testing.B) {
	base := b.TempDir()
	idx := newSpecIndex()
	for i := range benchManyPatterns {
		specs, err := compileWatchPattern(Literal(filepath.Join(base, "d"+strconv.Itoa(i)))+"/*", filepath.ToSlash(base))
		if err != nil {
			b.Fatal(err)
		}
		idx.add(specs)
	}
	path := filepath.ToSlash(filepath.Join(base, "d"+strconv.Itoa(benchManyPatterns-1), "file.go"))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !idx.match(path) {
			b.Fatal("no match")
		}
	}
}

func BenchmarkAddAmongManyPatterns(b *testing.B) {
	base := b.TempDir()
	fb := newFakeBackend()
	w := newFakeWatcher(b, base, fb, WithPaths(Literal(base)))
	for i := range benchManyPatterns {
		if err := w.Add(Literal(filepath.Join(base, "d"+strconv.Itoa(i))) + "/*"); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	i := 0
	for b.Loop() {
		i++
		if err := w.Add(Literal(filepath.Join(base, "e"+strconv.Itoa(i))) + "/*"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFlushIdle(b *testing.B) {
	w, err := New(WithPaths(Literal(b.TempDir()) + "/*"))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	ignore := func(Event) {}
	b.ReportAllocs()
	for b.Loop() {
		if err := w.Flush(ignore); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLiteralPlainPath(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = Literal("/home/user/project/src/main.go")
	}
}
