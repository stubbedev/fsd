package fsd

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"
)

const (
	stalledBuffer    = 8
	stalledFiles     = 400
	stalledSubdirs   = 50
	noisyFiles       = 3000
	controlDeadline  = 10 * time.Second
	ancestorFileName = "a.nix"
)

const windowsHandleFollows = "a Windows handle follows the directory it is open on, and nothing reports the move"

func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(controlDeadline):
		t.Fatalf("%s did not return while the consumer was not draining", what)
	}
}

func writeFiles(t *testing.T, dir string, n int) {
	t.Helper()
	for i := range n {
		if err := os.WriteFile(filepath.Join(dir, strconv.Itoa(i)), []byte("x"), testFilePerm); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAddRemoveAndCloseNeverWaitForTheConsumer(t *testing.T) {
	dir := t.TempDir()
	w, err := New(WithBuffer(stalledBuffer), WithPaths(Literal(dir)))
	if err != nil {
		t.Fatal(err)
	}
	writeFiles(t, dir, stalledFiles)
	var subs []string
	for i := range stalledSubdirs {
		sub := filepath.Join(dir, "sub"+strconv.Itoa(i))
		if err := os.Mkdir(sub, testDirPerm); err != nil {
			t.Fatal(err)
		}
		subs = append(subs, Literal(sub)+"/*")
	}
	within(t, "Add", func() {
		for _, pattern := range subs {
			if err := w.Add(pattern); err != nil {
				t.Error(err)
			}
		}
	})
	within(t, "Remove", func() {
		if err := w.Remove(subs...); err != nil {
			t.Error(err)
		}
	})
	more := filepath.Join(dir, "more")
	if err := os.Mkdir(more, testDirPerm); err != nil {
		t.Fatal(err)
	}
	writeFiles(t, more, stalledFiles)
	sawOverflow := false
	deadline := time.After(testEventTimeout)
	for !sawOverflow {
		select {
		case err := <-w.Errors():
			sawOverflow = errors.Is(err, ErrOverflow)
		case <-deadline:
			t.Fatal("a consumer that fell behind was never told about the overflow")
		}
	}
	within(t, "Close", func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	})
}

func TestEventsResumeAfterAnOverflow(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	fb := newFakeBackend()
	fb.eventsCh = make(chan rawEvent)
	const buffer = 2
	w := newFakeWatcher(t, base, fb, WithPaths("**"), WithBuffer(buffer))
	send := func(path string) {
		t.Helper()
		select {
		case fb.eventsCh <- rawEvent{path: path, kind: Create}:
		case <-time.After(fakeEventTimeout):
			t.Fatalf("the watcher stopped reading the backend at %s", path)
		}
	}
	for i := range 3 * buffer {
		send(filepath.Join(base, strconv.Itoa(i)))
	}
	select {
	case err := <-w.Errors():
		if !errors.Is(err, ErrOverflow) {
			t.Fatalf("error = %v, want ErrOverflow", err)
		}
	case <-time.After(fakeEventTimeout):
		t.Fatal("overflow not reported")
	}
	for i := range buffer {
		if ev, want := waitEvent(t, w, fakeEventTimeout), filepath.Join(base, strconv.Itoa(i)); ev.Path != want {
			t.Fatalf("queued event = %+v, want %s", ev, want)
		}
	}
	after := filepath.Join(base, "after")
	send(after)
	last := filepath.Join(base, strconv.Itoa(3*buffer-1))
	ev := waitEvent(t, w, fakeEventTimeout)
	if ev.Path == last {
		ev = waitEvent(t, w, fakeEventTimeout)
	}
	if ev.Path != after {
		t.Fatalf("event after overflow = %+v", ev)
	}
}

func TestAddExtendsAWatchedRootInsteadOfResyncingIt(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	for i := range 3 {
		if err := os.MkdirAll(filepath.Join(base, "d"+strconv.Itoa(i)), testDirPerm); err != nil {
			t.Fatal(err)
		}
	}
	fb := newFakeBackend()
	w := newFakeWatcher(t, base, fb, WithPaths("**"))
	before := fb.fullWatches()
	for i := range 3 {
		if err := w.Add(Literal(filepath.Join(base, "d"+strconv.Itoa(i))) + "/*"); err != nil {
			t.Fatal(err)
		}
	}
	if got := fb.fullWatches(); got != before {
		t.Fatalf("adding patterns under a watched root resynced it %d times", got-before)
	}
}

func TestPatternsOnEveryAncestorSeeAFileChange(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, testDirPerm); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(sub, ancestorFileName)
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	for _, fold := range []bool{false, isWindows} {
		t.Run(fmt.Sprintf("folded=%v", fold), func(t *testing.T) {
			w, err := New()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = w.Close() }()
			for dir := sub; filepath.Dir(dir) != dir; dir = filepath.Dir(dir) {
				pattern := Literal(dir) + "/*"
				if fold {
					pattern = string(appendFold(nil, pattern))
				}
				if err := w.Add(pattern); err != nil {
					t.Fatal(err)
				}
			}
			drainEvents(w, testSettleTime)
			if err := os.WriteFile(file, []byte("22"), testFilePerm); err != nil {
				t.Fatal(err)
			}
			waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
				return samePath(ev.Path, file)
			})
		})
	}
}

func TestEscapedMetacharactersMatchLiterally(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "odd[1]{x,y}")
	if err := os.Mkdir(dir, testDirPerm); err != nil {
		t.Fatal(err)
	}
	name := "a*b?.nix"
	if runtime.GOOS == "windows" {
		name = "a[b].nix"
	}
	w, err := New(WithPaths(Literal(dir) + "/*"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	file := filepath.Join(dir, name)
	if err := os.WriteFile(file, []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && samePath(ev.Path, file)
	})
}

func TestAnEscapedLiteralPathIsWatchedAtItsOwnRoot(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "a{b}")
	if err := os.Mkdir(dir, testDirPerm); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "x")
	w, err := New(WithPaths(Literal(file)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := os.WriteFile(file, []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Create && samePath(ev.Path, file)
	})
}

func TestChangesBeforeTheWatchAreNotReported(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, testDirPerm); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "before"), []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithPaths(Literal(root)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	assertNoWatcherEvents(t, w, testQuietTime)
}

func TestAShallowPatternIgnoresANoisySibling(t *testing.T) {
	root := t.TempDir()
	quiet := filepath.Join(root, "quiet")
	noisy := filepath.Join(root, "noisy", "deep")
	for _, dir := range []string{quiet, noisy} {
		if err := os.MkdirAll(dir, testDirPerm); err != nil {
			t.Fatal(err)
		}
	}
	w, err := New(WithPaths(Literal(root)+"/*", Literal(quiet)+"/*"), WithBuffer(noisyFiles/4))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	writeFiles(t, noisy, noisyFiles)
	file := filepath.Join(quiet, "x")
	if err := os.WriteFile(file, []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return samePath(ev.Path, file)
	})
}

func TestRemovingAnAncestorPatternKeepsANestedOne(t *testing.T) {
	root := t.TempDir()
	nested := filepath.Join(root, "a", "b")
	if err := os.MkdirAll(nested, testDirPerm); err != nil {
		t.Fatal(err)
	}
	ancestor := Literal(root)
	w, err := New(WithPaths(ancestor, Literal(nested)+"/*"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := w.Remove(ancestor); err != nil {
		t.Fatal(err)
	}
	drainEvents(w, testSettleTime)
	file := filepath.Join(nested, "x")
	if err := os.WriteFile(file, []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return samePath(ev.Path, file)
	})
	drainEvents(w, testSettleTime)
	if err := os.WriteFile(filepath.Join(root, "outside"), []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	assertNoWatcherEvents(t, w, testQuietTime)
}

func TestADirectoryMovedAwayStopsReporting(t *testing.T) {
	root := t.TempDir()
	elsewhere := t.TempDir()
	moved := filepath.Join(root, "moved", "deep")
	if err := os.MkdirAll(moved, testDirPerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithPaths(Literal(root)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	target := filepath.Join(elsewhere, "moved")
	if err := os.Rename(filepath.Join(root, "moved"), target); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Delete && samePath(ev.Path, filepath.Join(root, "moved"))
	})
	drainEvents(w, testSettleTime)
	if err := os.WriteFile(filepath.Join(target, "deep", "x"), []byte("x"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	assertNoWatcherEvents(t, w, testQuietTime)
}

func TestALiteralFileReportsEditsReplacementAndRecreation(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithPaths(Literal(file)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	is := func(kind EventKind) func(Event) bool {
		return func(ev Event) bool { return ev.Kind == kind && samePath(ev.Path, file) }
	}
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(text), testFilePerm); err != nil {
			t.Fatal(err)
		}
	}
	write("22")
	waitForEvent(t, w, testEventTimeout, is(Modify))
	replacement := filepath.Join(dir, "config.yaml.tmp")
	if err := os.WriteFile(replacement, []byte("333"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, file); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind != Delete && samePath(ev.Path, file)
	})
	drainEvents(w, testSettleTime)
	write("4444")
	waitForEvent(t, w, testEventTimeout, is(Modify))
	drainEvents(w, testSettleTime)
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, is(Delete))
	write("5")
	waitForEvent(t, w, testEventTimeout, is(Create))
	drainEvents(w, testSettleTime)
	write("66")
	waitForEvent(t, w, testEventTimeout, is(Modify))
}

func TestALiteralFileCreatedAfterTheWatchReportsEdits(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "later.yaml")
	w, err := New(WithPaths(Literal(file)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, file) })
	drainEvents(w, testSettleTime)
	if err := os.WriteFile(file, []byte("22"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Modify && samePath(ev.Path, file) })
}

func TestALiteralPathCreatedAsADirectoryReportsItsChildren(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "later")
	w, err := New(WithPaths(Literal(dir)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := os.Mkdir(dir, testDirPerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, dir) })
	child := filepath.Join(dir, "child")
	if err := os.WriteFile(child, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, child) })
	drainEvents(w, testSettleTime)
	if err := os.WriteFile(child, []byte("22"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Modify && samePath(ev.Path, child) })
}

func allocsToAddAmongLiteralFiles(t *testing.T, watched int, pattern func(file string) string) float64 {
	t.Helper()
	const added = 20
	dir := t.TempDir()
	writeFiles(t, dir, watched+added+1)
	w, err := New()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	file := func(i int) string { return filepath.Join(dir, strconv.Itoa(i)) }
	for i := range watched {
		if err := w.Add(Literal(file(i))); err != nil {
			t.Fatal(err)
		}
	}
	next := watched
	return testing.AllocsPerRun(added, func() {
		if err := w.Add(pattern(file(next))); err != nil {
			t.Fatal(err)
		}
		next++
	})
}

func TestAddingNextToManyLiteralFilesDoesNotRevisitThem(t *testing.T) {
	for name, pattern := range map[string]func(file string) string{
		"literal file":              Literal,
		"missing path below a file": func(file string) string { return Literal(filepath.Join(file, "default.nix")) },
		"children of a file":        func(file string) string { return Literal(file) + "/*" },
	} {
		t.Run(name, func(t *testing.T) {
			few := allocsToAddAmongLiteralFiles(t, 4, pattern)
			many := allocsToAddAmongLiteralFiles(t, 2000, pattern)
			if many > few*2 {
				t.Fatalf("adding next to 2000 literal files takes %.0f allocations, next to 4 it takes %.0f", many, few)
			}
		})
	}
}

func TestAMissingPathAddedToAWatchedDirectoryIsSeenWhenCreated(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, 1)
	w, err := New(WithPaths(Literal(filepath.Join(dir, "0"))))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	target := filepath.Join(dir, "a", "b", "c.nix")
	if err := w.Add(Literal(target)); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(target), testDirPerm); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, target) })
	drainEvents(w, testSettleTime)
	if err := os.WriteFile(target, []byte("22"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Modify && samePath(ev.Path, target) })
}

func TestFlushHandsOverEveryChangeMadeBeforeIt(t *testing.T) {
	dir := t.TempDir()
	w, err := New(WithPaths(Literal(dir) + "/*"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	const files = 50
	created := make(map[string]bool, files)
	for i := range files {
		path := filepath.Join(dir, strconv.Itoa(i))
		if err := os.WriteFile(path, []byte("x"), testFilePerm); err != nil {
			t.Fatal(err)
		}
		created[path] = false
	}
	seen := func(ev Event) {
		if ev.Kind == Create {
			created[ev.Path] = true
		}
	}
	missing := func() int {
		count := 0
		for _, ok := range created {
			if !ok {
				count++
			}
		}
		return count
	}
	if err := w.Flush(seen); err != nil {
		t.Fatal(err)
	}
	if exactFlush {
		if n := missing(); n > 0 {
			t.Fatalf("flush handed over %d of %d creations made before it", files-n, files)
		}
		return
	}
	deadline := time.Now().Add(testEventTimeout)
	for missing() > 0 && time.Now().Before(deadline) {
		if err := w.Flush(seen); err != nil {
			t.Fatal(err)
		}
	}
	if n := missing(); n > 0 {
		t.Fatalf("flush handed over %d of %d creations", files-n, files)
	}
}

func TestFlushAfterCloseFails(t *testing.T) {
	w, err := New()
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(func(Event) {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("flush after close = %v, want ErrClosed", err)
	}
}

func TestAFlushOnlyWatcherHandsOverChangesOnlyThroughFlush(t *testing.T) {
	dir := t.TempDir()
	w, err := New(WithPaths(Literal(dir)+"/*"), WithFlushOnly())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	file := filepath.Join(dir, "a")
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-w.Events():
		t.Fatalf("a flush-only watcher delivered %+v without a flush", ev)
	case <-time.After(testSettleTime):
	}
	var got []Event
	deadline := time.Now().Add(testEventTimeout)
	for len(got) == 0 && time.Now().Before(deadline) {
		if err := w.Flush(func(ev Event) { got = append(got, ev) }); err != nil {
			t.Fatal(err)
		}
		if exactFlush && len(got) == 0 {
			t.Fatal("flush handed over nothing for a change made before it")
		}
	}
	if len(got) == 0 || got[0].Kind != Create || !samePath(got[0].Path, file) {
		t.Fatalf("flushed %+v, want the creation of %s", got, file)
	}
}

func TestAFlushOnlyWatcherReportsAnOverflowOnFlush(t *testing.T) {
	if !exactFlush {
		t.Skip("FSEvents hands changes over in batches of its own, so how many queue up between flushes is not fixed")
	}
	dir := t.TempDir()
	const buffer = 4
	w, err := New(WithPaths(Literal(dir)+"/*"), WithFlushOnly(), WithBuffer(buffer))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	writeFiles(t, dir, 4*buffer)
	count := 0
	if err := w.Flush(func(Event) { count++ }); err != nil {
		t.Fatal(err)
	}
	if count != buffer {
		t.Fatalf("flushed %d events, want the %d that fit", count, buffer)
	}
	select {
	case err := <-w.Errors():
		if !errors.Is(err, ErrOverflow) {
			t.Fatalf("error = %v, want ErrOverflow", err)
		}
	default:
		t.Fatal("an overflow past the buffer was not reported by the time flush returned")
	}
}

func TestAPatternBehindASymlinkInsideAWatchedDirectoryIsSeen(t *testing.T) {
	for _, parent := range []string{"/*", "/**"} {
		t.Run(parent, func(t *testing.T) {
			base := t.TempDir()
			target := filepath.Join(base, "target", "sub")
			if err := os.MkdirAll(target, testDirPerm); err != nil {
				t.Fatal(err)
			}
			tree := filepath.Join(base, "tree")
			if err := os.Mkdir(tree, testDirPerm); err != nil {
				t.Fatal(err)
			}
			link := filepath.Join(tree, "link")
			if err := os.Symlink(filepath.Join(base, "target"), link); err != nil {
				t.Skipf("symlinks unavailable: %v", err)
			}
			w, err := New(WithPaths(Literal(tree)+parent, Literal(filepath.Join(link, "sub"))+"/*"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = w.Close() }()
			if err := os.WriteFile(filepath.Join(target, "f"), []byte("1"), testFilePerm); err != nil {
				t.Fatal(err)
			}
			file := filepath.Join(link, "sub", "f")
			waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, file) })
		})
	}
}

func TestADirectoryCreatedBeforeTheWatchAndWrittenAfterDoesNotReplayItsCreation(t *testing.T) {
	gitDir := filepath.Join(t.TempDir(), ".git")
	for _, dir := range []string{filepath.Join(gitDir, "refs", "heads"), filepath.Join(gitDir, "objects", "ab")} {
		if err := os.MkdirAll(dir, testDirPerm); err != nil {
			t.Fatal(err)
		}
	}
	w, err := New(WithPaths(Literal(gitDir)+"/*", Literal(filepath.Join(gitDir, "refs"))+"/*", Literal(filepath.Join(gitDir, "refs", "heads"))+"/*"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := os.WriteFile(filepath.Join(gitDir, "objects", "ab", "cd"), nil, testFilePerm); err != nil {
		t.Fatal(err)
	}
	head := filepath.Join(gitDir, "HEAD")
	if err := os.WriteFile(head, []byte("ref: refs/heads/main\n"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(gitDir, "objects")
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		if isPathUnder(objects, ev.Path) {
			t.Fatalf("a directory that existed before the watch was reported: %+v", ev)
		}
		return samePath(ev.Path, head)
	})
}

func TestClosingReportsNoError(t *testing.T) {
	dir := t.TempDir()
	for range 50 {
		w, err := New(WithPaths(Literal(dir) + "/*"))
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		for err := range w.Errors() {
			t.Fatalf("close reported %v", err)
		}
	}
}

func TestADirectoryWatchedUnderTwoPathsReportsBoth(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "real")
	if err := os.Mkdir(dir, testDirPerm); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	direct, linked := Literal(dir)+"/**", Literal(link)+"/**"
	w, err := New(WithPaths(direct, linked))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	expect := func(name string, dirs ...string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte("1"), testFilePerm); err != nil {
			t.Fatal(err)
		}
		missing := make(map[string]bool)
		for _, d := range dirs {
			missing[filepath.Join(d, name)] = true
		}
		waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
			if ev.Kind == Create {
				delete(missing, ev.Path)
			}
			return len(missing) == 0
		})
	}
	expect("both", dir, link)
	if err := w.Remove(linked); err != nil {
		t.Fatal(err)
	}
	expect("direct", dir)
	if err := w.Add(linked); err != nil {
		t.Fatal(err)
	}
	if err := w.Remove(direct); err != nil {
		t.Fatal(err)
	}
	expect("linked", link)
}

func TestAWatchedRootThatIsRemovedAndRecreatedKeepsReporting(t *testing.T) {
	const movedAway = "root moved away"
	tests := []struct {
		name   string
		remove func(base, outside string) error
	}{
		{name: "root", remove: func(base, _ string) error { return os.RemoveAll(filepath.Join(base, "a", "src")) }},
		{name: "parent of the root", remove: func(base, _ string) error { return os.RemoveAll(filepath.Join(base, "a")) }},
		{name: movedAway, remove: func(base, outside string) error {
			return os.Rename(filepath.Join(base, "a", "src"), filepath.Join(outside, "src"))
		}},
	}
	for _, tc := range tests {
		for _, pause := range []time.Duration{0, testQuietTime} {
			t.Run(tc.name+" after "+pause.String(), func(t *testing.T) {
				if isWindows && tc.name == movedAway {
					t.Skip(windowsHandleFollows)
				}
				base, outside := t.TempDir(), t.TempDir()
				src := filepath.Join(base, "a", "src")
				if err := os.MkdirAll(src, testDirPerm); err != nil {
					t.Fatal(err)
				}
				w, err := New(WithPaths(Literal(src) + "/**"))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = w.Close() }()
				for _, name := range []string{"first", "second"} {
					if err := tc.remove(base, outside); err != nil {
						if isWindows {
							t.Skipf("the directory cannot be removed while it is watched: %v", err)
						}
						t.Fatal(err)
					}
					time.Sleep(pause)
					if err := os.MkdirAll(filepath.Join(src, "sub"), testDirPerm); err != nil {
						t.Fatal(err)
					}
					file := filepath.Join(src, "sub", name)
					if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
						t.Fatal(err)
					}
					waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, file) })
					drainEvents(w, testSettleTime)
					outside = t.TempDir()
				}
			})
		}
	}
}

func TestAFlushReportsWhatARecreatedRootHolds(t *testing.T) {
	src := filepath.Join(t.TempDir(), "src")
	if err := os.Mkdir(src, testDirPerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithPaths(Literal(src)+"/**"), WithFlushOnly())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := errors.Join(os.RemoveAll(src), os.Mkdir(src, testDirPerm)); err != nil {
		if isWindows {
			t.Skipf("the directory cannot be recreated while it is watched: %v", err)
		}
		t.Fatal(err)
	}
	file := filepath.Join(src, "f")
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	found := false
	for deadline := time.Now().Add(testEventTimeout); !found && time.Now().Before(deadline); {
		if err := w.Flush(func(ev Event) { found = found || ev.Kind == Create && samePath(ev.Path, file) }); err != nil {
			t.Fatal(err)
		}
		if exactFlush {
			break
		}
	}
	if !found {
		t.Fatal("flush did not report a file in the recreated root")
	}
}

func TestAnUnreadableDirectoryDoesNotAffectItsSiblings(t *testing.T) {
	if isWindows || os.Geteuid() == 0 {
		t.Skip("directory permissions do not stop this user from reading")
	}
	dir := t.TempDir()
	locked := filepath.Join(dir, "locked")
	if err := os.Mkdir(locked, testDirPerm); err != nil {
		t.Fatal(err)
	}
	kept := filepath.Join(locked, "kept")
	sibling := filepath.Join(dir, "sibling")
	for _, path := range []string{kept, sibling} {
		if err := os.WriteFile(path, []byte("1"), testFilePerm); err != nil {
			t.Fatal(err)
		}
	}
	w, err := New(WithPaths(Literal(dir) + "/**"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(locked, testDirPerm) }()
	if err := os.WriteFile(sibling, []byte("22"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(testEventTimeout)
	for {
		select {
		case ev := <-w.Events():
			if ev.Kind == Delete {
				t.Fatalf("nothing was deleted, got %+v", ev)
			}
			if ev.Path == sibling {
				return
			}
		case <-deadline:
			t.Fatal("the change next to an unreadable directory was not reported")
		}
	}
}

func TestAWatchedRootThatIsMovedAwayIsReportedAsDeleted(t *testing.T) {
	src := filepath.Join(t.TempDir(), "src")
	if err := os.Mkdir(src, testDirPerm); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(src, "f")
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithPaths(Literal(src) + "/**"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if isWindows {
		t.Skip(windowsHandleFollows)
	}
	if err := os.Rename(src, filepath.Join(t.TempDir(), "src")); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		return ev.Kind == Delete && ev.IsDir && samePath(ev.Path, src)
	})
}

func TestAWriteLongAfterACreationIsNoSecondCreation(t *testing.T) {
	dir := t.TempDir()
	w, err := New(WithPaths(Literal(dir) + "/*"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	file := filepath.Join(dir, "f")
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, file) })
	drainEvents(w, testQuietTime)
	if err := os.WriteFile(file, []byte("22"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, testEventTimeout, func(ev Event) bool {
		if ev.Kind == Create {
			t.Fatalf("a write was reported as a creation: %+v", ev)
		}
		return ev.Kind == Modify && samePath(ev.Path, file)
	})
}

func TestCloseDuringAFlush(t *testing.T) {
	const (
		rounds = 20
		files  = 50
	)
	for range rounds {
		dir := t.TempDir()
		w, err := New(WithPaths(Literal(dir)+"/**"), WithFlushOnly())
		if err != nil {
			t.Fatal(err)
		}
		writeFiles(t, dir, files)
		flushed := make(chan error)
		started := make(chan struct{})
		go func() {
			close(started)
			var err error
			for err == nil {
				err = w.Flush(func(Event) {})
			}
			flushed <- err
		}()
		<-started
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-flushed; !errors.Is(err, ErrClosed) {
			t.Fatalf("a flush during Close failed with %v, want %v", err, ErrClosed)
		}
	}
}
