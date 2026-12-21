package fsd

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestMatcherSyntax(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		pattern string
		path    string
		want    bool
	}{
		{name: "star segment", pattern: "*.go", path: "main.go", want: true},
		{name: "star no slash", pattern: "*.go", path: "a/main.go", want: false},
		{name: "double star zero", pattern: "**/*.go", path: "main.go", want: true},
		{name: "double star nested", pattern: "**/*.go", path: "a/b/main.go", want: true},
		{name: "double star wrong suffix", pattern: "**/*.go", path: "a/b/main.txt", want: false},
		{name: "double star only", pattern: "**", path: "a/b/c", want: true},
		{name: "double star only single", pattern: "**", path: "c", want: true},
		{name: "prefixed double star", pattern: "src/**/*.go", path: "src/main.go", want: true},
		{name: "prefixed double star deep", pattern: "src/**/*.go", path: "src/a/b/main.go", want: true},
		{name: "prefixed double star other root", pattern: "src/**/*.go", path: "other/main.go", want: false},
		{name: "question mark", pattern: "a?c", path: "abc", want: true},
		{name: "question mark multibyte", pattern: "a?c", path: "aæc", want: true},
		{name: "question mark length", pattern: "a?c", path: "ac", want: false},
		{name: "class range", pattern: "[a-c].go", path: "b.go", want: true},
		{name: "class range miss", pattern: "[a-c].go", path: "d.go", want: false},
		{name: "class negated", pattern: "[!0-9].go", path: "a.go", want: true},
		{name: "class negated miss", pattern: "[!0-9].go", path: "4.go", want: false},
		{name: "escaped star", pattern: `\*.go`, path: "*.go", want: true},
		{name: "escaped star literal", pattern: `\*.go`, path: "a.go", want: false},
		{name: "star backtrack", pattern: "a*b*c", path: "axxbyyc", want: true},
		{name: "star backtrack miss", pattern: "a*b*c", path: "axxbyyd", want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m, err := compileMatcher([]string{tc.pattern})
			if err != nil {
				t.Fatalf("compile %q: %v", tc.pattern, err)
			}
			if got := m.match(tc.path); got != tc.want {
				t.Fatalf("match(%q, %q) = %v, want %v", tc.pattern, tc.path, got, tc.want)
			}
		})
	}
}

func TestMatcherBraceExpansion(t *testing.T) {
	t.Parallel()
	m, err := compileFilterPatterns([]string{"**/*.{go,md}"}, "/base")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/base/a.go", "/base/x/y.md", "/base/x/y.go"} {
		if !m[0].match(path) {
			t.Errorf("pattern should match %q", path)
		}
	}
	for _, path := range []string{"/base/a.txt", "/base/x/y.go.bak"} {
		if m[0].match(path) {
			t.Errorf("pattern should not match %q", path)
		}
	}
}

func TestMatcherDescendantQueries(t *testing.T) {
	t.Parallel()
	m, err := compileFilterPatterns([]string{"**/node_modules/**"}, "/base")
	if err != nil {
		t.Fatal(err)
	}
	if !m[0].allDescendantsMatched("/base/node_modules") {
		t.Fatal("node_modules should be prunable")
	}
	if !m[0].allDescendantsMatched("/base/a/node_modules") {
		t.Fatal("nested node_modules should be prunable")
	}
	if m[0].allDescendantsMatched("/base/a/node_modules2") {
		t.Fatal("node_modules2 should not be pruned")
	}

	exact, err := compileFilterPatterns([]string{"src/a.go"}, "/base")
	if err != nil {
		t.Fatal(err)
	}
	if !exact[0].canMatchDescendant("/base") {
		t.Fatal("base can contain a match")
	}
	if !exact[0].canMatchDescendant("/base/src") {
		t.Fatal("src can contain a match")
	}
	if exact[0].canMatchDescendant("/base/other") {
		t.Fatal("other cannot contain a match")
	}
}

func TestMatcherErrors(t *testing.T) {
	t.Parallel()
	for _, pattern := range []string{"[abc", `a\`} {
		if _, err := compileMatcher([]string{pattern}); err == nil {
			t.Errorf("compile %q should fail", pattern)
		}
	}
}

func TestWatchSpecRoots(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	dir := filepath.Join(base, "src")
	if err := os.MkdirAll(filepath.Join(dir, "sub"), testDirPerm); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(base, "file.txt")
	if err := os.WriteFile(file, []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	baseSlash := filepath.ToSlash(base)

	t.Run("literal directory", func(t *testing.T) {
		specs, err := compileWatchPattern(filepath.Join(base, "src"), baseSlash)
		if err != nil {
			t.Fatal(err)
		}
		if len(specs) != 1 || specs[0].root != dir {
			t.Fatalf("root = %q, want %q", specs[0].root, dir)
		}
		if !specs[0].match(filepath.ToSlash(filepath.Join(dir, "a"))) {
			t.Fatal("should match child file")
		}
		if !specs[0].match(filepath.ToSlash(filepath.Join(dir, "sub", "b"))) {
			t.Fatal("should match nested file")
		}
		if specs[0].match(filepath.ToSlash(base)) {
			t.Fatal("should not match root itself")
		}
	})

	t.Run("literal file", func(t *testing.T) {
		specs, err := compileWatchPattern(file, baseSlash)
		if err != nil {
			t.Fatal(err)
		}
		if len(specs) != 1 || specs[0].root != base {
			t.Fatalf("root = %q, want %q", specs[0].root, base)
		}
		if !specs[0].match(filepath.ToSlash(file)) {
			t.Fatal("should match file")
		}
		if specs[0].match(filepath.ToSlash(filepath.Join(base, "other.txt"))) {
			t.Fatal("should not match sibling")
		}
	})

	t.Run("missing literal path", func(t *testing.T) {
		missing := filepath.Join(base, "missing.txt")
		specs, err := compileWatchPattern(missing, baseSlash)
		if err != nil {
			t.Fatal(err)
		}
		if len(specs) != 1 || specs[0].root != base {
			t.Fatalf("root = %q, want %q", specs[0].root, base)
		}
		if !specs[0].match(filepath.ToSlash(missing)) {
			t.Fatal("should match missing path itself")
		}
		if !specs[0].match(filepath.ToSlash(filepath.Join(missing, "child"))) {
			t.Fatal("should match descendants if missing path becomes a directory")
		}
	})

	t.Run("glob pattern", func(t *testing.T) {
		specs, err := compileWatchPattern("src/**/*.go", baseSlash)
		if err != nil {
			t.Fatal(err)
		}
		if len(specs) != 1 || specs[0].root != dir {
			t.Fatalf("root = %q, want %q", specs[0].root, dir)
		}
		if !specs[0].match(filepath.ToSlash(filepath.Join(dir, "a.go"))) {
			t.Fatal("should match direct file")
		}
		if !specs[0].match(filepath.ToSlash(filepath.Join(dir, "sub", "b.go"))) {
			t.Fatal("should match nested file")
		}
		if specs[0].match(filepath.ToSlash(filepath.Join(base, "a.go"))) {
			t.Fatal("should not match outside static root")
		}
	})
}

func TestNormalizeAbsPattern(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		pattern  string
		base     string
		wantRoot string
		wantSegs []string
	}{
		{name: "posix absolute", pattern: "/x/y", base: "/b", wantRoot: "/", wantSegs: []string{"x", "y"}},
		{name: "posix relative", pattern: "x/y", base: "/b", wantRoot: "/", wantSegs: []string{"b", "x", "y"}},
		{name: "posix parent", pattern: "../x", base: "/b/c", wantRoot: "/", wantSegs: []string{"b", "x"}},
		{name: "drive absolute", pattern: "C:/x/y", base: "D:/b", wantRoot: "C:/", wantSegs: []string{"x", "y"}},
		{name: "drive relative to base", pattern: "x", base: "C:/b", wantRoot: "C:/", wantSegs: []string{"b", "x"}},
		{name: "drive root", pattern: "C:/", base: "/b", wantRoot: "C:/"},
		{name: "base drive root", pattern: "x", base: "C:/", wantRoot: "C:/", wantSegs: []string{"x"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root, segs := normalizeAbsPattern(tc.pattern, tc.base)
			if root != tc.wantRoot || !slices.Equal(segs, tc.wantSegs) {
				t.Fatalf("normalizeAbsPattern(%q, %q) = (%q, %q), want (%q, %q)", tc.pattern, tc.base, root, segs, tc.wantRoot, tc.wantSegs)
			}
		})
	}
}
