package fsd

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

const (
	benchManyPatterns = 10000
	benchLiteralFiles = 4096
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
		if !w.accepts(raw.kind, raw.path) {
			b.Fatal("rejected")
		}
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

func literalFiles(b *testing.B, dirs, perDir int) []string {
	b.Helper()
	base := b.TempDir()
	var patterns []string
	for d := range dirs {
		dir := filepath.Join(base, strconv.Itoa(d))
		if err := os.Mkdir(dir, testDirPerm); err != nil {
			b.Fatal(err)
		}
		for f := range perDir {
			file := filepath.Join(dir, strconv.Itoa(f))
			if err := os.WriteFile(file, nil, testFilePerm); err != nil {
				b.Fatal(err)
			}
			patterns = append(patterns, Literal(file))
		}
	}
	return patterns
}

func BenchmarkLiteralFiles(b *testing.B) {
	for _, shape := range []struct {
		name         string
		dirs, perDir int
	}{
		{name: "one directory", dirs: 1, perDir: benchLiteralFiles},
		{name: "a directory each", dirs: benchLiteralFiles, perDir: 1},
	} {
		patterns := literalFiles(b, shape.dirs, shape.perDir)
		open := func(b *testing.B) *Watcher {
			b.Helper()
			w, err := New(WithFlushOnly())
			if err != nil {
				b.Fatal(err)
			}
			return w
		}
		b.Run("add/"+shape.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				w := open(b)
				for _, pattern := range patterns {
					if err := w.Add(pattern); err != nil {
						b.Fatal(err)
					}
				}
				_ = w.Close()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(patterns)), "ns/pattern")
		})
		b.Run("replace/"+shape.name, func(b *testing.B) {
			w := open(b)
			defer func() { _ = w.Close() }()
			if err := w.Add(patterns...); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := w.Remove(patterns[0]); err != nil {
					b.Fatal(err)
				}
				if err := w.Add(patterns[0]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkUnmatchedWrites(b *testing.B) {
	dir := b.TempDir()
	w, err := New(WithBaseDir(dir), WithPaths("**/*.go"))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	var logs [2]*os.File
	for i := range logs {
		if logs[i], err = os.Create(filepath.Join(dir, strconv.Itoa(i))); err != nil {
			b.Fatal(err)
		}
		defer func() { _ = logs[i].Close() }()
	}
	line := []byte("x")
	b.ReportAllocs()
	for b.Loop() {
		for _, log := range logs {
			if _, err := log.WriteAt(line, 0); err != nil {
				b.Fatal(err)
			}
		}
	}
}
