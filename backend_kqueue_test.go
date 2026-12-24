//go:build !fsd_poll && (freebsd || openbsd || netbsd || dragonfly)

package fsd

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func kqueueOf(t *testing.T, w *Watcher) *kqueueBackend {
	t.Helper()
	b, ok := w.be.(*kqueueBackend)
	if !ok {
		t.Fatalf("backend is %T", w.be)
	}
	return b
}

func watchesPath(t *testing.T, w *Watcher, path string) bool {
	t.Helper()
	b := kqueueOf(t, w)
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.byPath[path]
	return ok
}

func TestKqueueOpensOnlyFilesWhoseWritesAreWanted(t *testing.T) {
	dir := t.TempDir()
	source, other := filepath.Join(dir, "a.go"), filepath.Join(dir, "a.txt")
	for _, path := range []string{source, other} {
		if err := os.WriteFile(path, []byte("1"), testFilePerm); err != nil {
			t.Fatal(err)
		}
	}
	sources := Literal(dir) + "/*.go"
	w, err := New(WithPaths(sources))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if !watchesPath(t, w, source) || watchesPath(t, w, other) {
		t.Fatal("the open files are not exactly those the pattern matches")
	}
	for _, added := range []string{Literal(other), Literal(dir) + "/*.txt", Literal(dir) + "/**"} {
		if err := w.Add(added); err != nil {
			t.Fatal(err)
		}
		if !watchesPath(t, w, other) {
			t.Fatalf("adding %s did not open the file it matches", added)
		}
		if err := os.WriteFile(other, []byte("22"), testFilePerm); err != nil {
			t.Fatal(err)
		}
		waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Modify && ev.Path == other })
		drainEvents(w, testSettleTime)
		if err := w.Remove(added); err != nil {
			t.Fatal(err)
		}
		if watchesPath(t, w, other) {
			t.Fatalf("removing %s left the file it matched open", added)
		}
	}
	quiet, err := New(WithPaths(Literal(dir)+"/**"), WithKinds(Create, Delete))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = quiet.Close() }()
	if watchesPath(t, quiet, source) {
		t.Fatal("a watcher that drops modify events keeps files open")
	}
}

func TestKqueueReportsFileCreatedBetweenRegistrationAndListingOnce(t *testing.T) {
	root, staging := t.TempDir(), t.TempDir()
	for _, name := range []string{"a", "b"} {
		if err := os.MkdirAll(filepath.Join(staging, "tree", name, "sub"), testDirPerm); err != nil {
			t.Fatal(err)
		}
	}
	tree := filepath.Join(root, "tree")
	other := map[string]string{
		filepath.Join(tree, "a", "sub"): filepath.Join(tree, "b", "late"),
		filepath.Join(tree, "b", "sub"): filepath.Join(tree, "a", "late"),
	}
	var late string
	w := watchWithPruneHook(t, defaultKinds, func(dir string) {
		path, ok := other[dir]
		if !ok || late != "" {
			return
		}
		late = path
		if err := os.WriteFile(late, nil, testFilePerm); err != nil {
			t.Error(err)
		}
	})
	if err := w.Add(Literal(root) + "/**"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(staging, "tree"), tree); err != nil {
		t.Fatal(err)
	}
	if creates := flushedCreates(t, w)[late]; creates != 1 {
		t.Fatalf("%q was reported created %d times, want once", late, creates)
	}
}

func TestKqueueRegistersEachLevelInOneSubmission(t *testing.T) {
	const siblings = 2 * kqueueMaxPending
	root := t.TempDir()
	for i := range siblings {
		if err := os.MkdirAll(filepath.Join(root, strconv.Itoa(i), "sub"), testDirPerm); err != nil {
			t.Fatal(err)
		}
	}
	w, err := New(WithFlushOnly(), WithPaths(Literal(root)+"/**"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	const want = 1 + 2*siblings/kqueueMaxPending
	if got := kqueueOf(t, w).submission; got != want {
		t.Fatalf("watching %d directories took %d submissions, want %d", 1+2*siblings, got, want)
	}
}
