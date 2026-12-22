//go:build windows && !fsd_poll

package fsd

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

func dirWithShortName(t *testing.T) (base, long, short string) {
	t.Helper()
	base = t.TempDir()
	long = filepath.Join(base, "a directory with a long name")
	if err := os.Mkdir(long, testDirPerm); err != nil {
		t.Fatal(err)
	}
	short = filepath.Join(base, filepath.Base(shortPath(t, long)))
	if samePath(short, long) {
		t.Skip("the volume does not generate short names")
	}
	return base, long, short
}

func TestWindowsAPatternThroughAShortNameIsSeenNextToItsAncestor(t *testing.T) {
	base, long, short := dirWithShortName(t)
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

func TestWindowsAWriteThroughAShortNameMatchesTheLongPath(t *testing.T) {
	base, long, short := dirWithShortName(t)
	const name = "a file with a long name.txt"
	file := filepath.Join(long, name)
	if err := os.WriteFile(file, []byte("1"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithPaths(Literal(base)+"/*", Literal(file)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	expect := func(kind EventKind) {
		t.Helper()
		waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == kind && samePath(ev.Path, file) })
	}
	if err := os.WriteFile(filepath.Join(short, name), []byte("22"), testFilePerm); err != nil {
		t.Fatal(err)
	}
	expect(Modify)
	if err := os.Remove(filepath.Join(short, name)); err != nil {
		t.Fatal(err)
	}
	expect(Delete)
}

func TestWindowsExpandBelowKeepsTheRootAsGiven(t *testing.T) {
	_, long, short := dirWithShortName(t)
	const sub = "another long directory name"
	if err := os.Mkdir(filepath.Join(long, sub), testDirPerm); err != nil {
		t.Fatal(err)
	}
	shortSub := filepath.Base(shortPath(t, filepath.Join(long, sub)))
	tests := []struct {
		name string
		path string
		want string
	}{
		{name: "existing", path: filepath.Join(short, shortSub), want: filepath.Join(short, sub)},
		{name: "gone below an existing directory", path: filepath.Join(short, shortSub, "gone~1", "f"), want: filepath.Join(short, sub, "gone~1", "f")},
		{name: "gone below a short directory", path: filepath.Join(short, shortSub, "gone", "f"), want: filepath.Join(short, sub, "gone", "f")},
		{name: "a tilde in a long name", path: filepath.Join(short, "backup.txt~"), want: filepath.Join(short, "backup.txt~")},
		{name: "no short component", path: filepath.Join(short, "f"), want: filepath.Join(short, "f")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			names := newShortNames(longPath)
			if got := names.expandBelow(short, tc.path); !samePath(got, tc.want) {
				t.Fatalf("expandBelow(%q, %q) = %q, want %q", short, tc.path, got, tc.want)
			}
		})
	}
}

func TestWindowsAFlushSeesChangesWhileAnEarlierFlushingThreadIsBusy(t *testing.T) {
	const rounds = 20
	dir := t.TempDir()
	w, err := New(WithPaths(Literal(dir)+"/*"), WithFlushOnly())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	flushSees := func(name string) {
		file := filepath.Join(dir, name)
		if err := os.WriteFile(file, nil, testFilePerm); err != nil {
			t.Error(err)
			return
		}
		found := false
		if err := w.Flush(func(ev Event) { found = found || samePath(ev.Path, file) }); err != nil {
			t.Error(err)
		} else if !found {
			t.Errorf("a flush right after creating %s did not report it", name)
		}
	}
	flushed := make(chan struct{})
	var stop atomic.Bool
	var spins int
	var busy sync.WaitGroup
	busy.Go(func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		flushSees("first")
		close(flushed)
		for !stop.Load() {
			spins++
		}
	})
	<-flushed
	for i := range rounds {
		flushSees(strconv.Itoa(i))
	}
	stop.Store(true)
	busy.Wait()
}

func TestWindowsAPatternBeyondARedirectIsWatchedThere(t *testing.T) {
	redirects := map[string]func(target, link string) error{
		"junction": func(target, link string) error {
			return exec.Command("cmd", "/c", "mklink", "/J", link, target).Run()
		},
		"symlink": os.Symlink,
	}
	for name, redirect := range redirects {
		for _, below := range []string{"", filepath.Join("a", "b", "c", "d", "e")} {
			t.Run(name+"/"+strconv.Itoa(len(below)), func(t *testing.T) {
				target, base := t.TempDir(), t.TempDir()
				if err := os.MkdirAll(filepath.Join(target, below), testDirPerm); err != nil {
					t.Fatal(err)
				}
				link := filepath.Join(base, "link")
				if err := redirect(target, link); err != nil {
					t.Fatal(err)
				}
				w, err := New(WithPaths(Literal(base)+"/**", Literal(filepath.Join(link, below))+"/*"))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = w.Close() }()
				if err := os.WriteFile(filepath.Join(target, below, "f"), nil, testFilePerm); err != nil {
					t.Fatal(err)
				}
				seen := filepath.Join(link, below, "f")
				waitForEvent(t, w, testEventTimeout, func(ev Event) bool { return ev.Kind == Create && samePath(ev.Path, seen) })
			})
		}
	}
}

func TestWindowsAShortDirectoryIsLookedUpAgainOnlyOnceItIsGone(t *testing.T) {
	const (
		root  = `C:\root`
		short = `C:\root\LONGDI~1`
	)
	tests := []struct {
		name    string
		removed string
		again   bool
	}{
		{name: "nothing removed"},
		{name: "removed under its short name", removed: short, again: true},
		{name: "removed under its long name", removed: `C:\root\long directory`, again: true},
		{name: "an entry below it removed", removed: short + `\f`},
		{name: "a neighbour removed", removed: `C:\root\long directory 2`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			long, lookups := "long directory", 0
			names := newShortNames(func(path string) (string, error) {
				lookups++
				return strings.ReplaceAll(path, "LONGDI~1", long), nil
			})
			expect := func(entry, dir string) {
				t.Helper()
				if got, want := names.expandBelow(root, filepath.Join(short, entry)), filepath.Join(root, dir, entry); got != want {
					t.Fatalf("expanded to %q, want %q", got, want)
				}
				names.endBatch()
			}
			expect("a", long)
			expect("b", long)
			if lookups != 1 {
				t.Fatalf("two batches under one short directory took %d lookups, want 1", lookups)
			}
			if tc.removed != "" {
				names.forget(tc.removed, names.expandBelow(root, tc.removed))
			}
			before := long
			long = "long directory 3"
			if tc.again {
				expect("c", long)
			} else {
				expect("c", before)
			}
		})
	}
}

func TestWindowsAGoneShortNameIsAskedForOncePerBatch(t *testing.T) {
	const entries = 100
	lookups := 0
	names := newShortNames(func(string) (string, error) {
		lookups++
		return "", os.ErrNotExist
	})
	for batch := 1; batch <= 2; batch++ {
		for i := range entries {
			path := filepath.Join(`C:\root\LONGDI~1`, strconv.Itoa(i))
			if got := names.expandBelow(`C:\root`, path); got != path {
				t.Fatalf("expanded to %q, want %q", got, path)
			}
		}
		names.endBatch()
		if lookups != batch {
			t.Fatalf("%d batches took %d lookups", batch, lookups)
		}
	}
}

func TestWindowsCloseDuringAFlush(t *testing.T) {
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
