package fsd

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const (
	everyKind     = defaultKinds | 1<<Attrib | 1<<Open | 1<<CloseWrite | 1<<CloseNoWrite | renameKinds
	readOnlyPerm  = 0o444
	accessedBytes = 16
)

func TestEventKindNames(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind EventKind
		want string
	}{
		{Create, eventCreateName},
		{Modify, eventModifyName},
		{Delete, eventDeleteName},
		{Attrib, eventAttribName},
		{Open, eventOpenName},
		{CloseWrite, eventCloseWriteName},
		{CloseNoWrite, eventCloseNoWriteName},
		{MoveIn, eventMoveInName},
		{MoveOut, eventMoveOutName},
		{lastKind + 1, eventUnknown},
	} {
		if got := tc.kind.String(); got != tc.want {
			t.Errorf("EventKind(%d).String() = %q, want %q", tc.kind, got, tc.want)
		}
	}
}

func expectedKinds() kindSet {
	switch backendName {
	case "inotify":
		return everyKind
	case "FSEvents", "ReadDirectoryChangesExW":
		return defaultKinds | 1<<Attrib | renameKinds
	case "kqueue":
		if runtime.GOOS == "freebsd" || runtime.GOOS == "netbsd" {
			return everyKind &^ renameKinds
		}
	}
	return defaultKinds | 1<<Attrib
}

func TestUnsupportedKindsFailNew(t *testing.T) {
	t.Parallel()
	want := expectedKinds()
	if supportedKinds != want {
		t.Fatalf("the %s backend on %s supports %08b, want %08b", backendName, runtime.GOOS, supportedKinds, want)
	}
	for k := range everyKind.each {
		t.Run(k.String(), func(t *testing.T) {
			t.Parallel()
			w, err := New(WithBaseDir(t.TempDir()), WithKinds(Create, k))
			if want.has(k) {
				if err != nil {
					t.Fatalf("New with %s: %v", k, err)
				}
				_ = w.Close()
				return
			}
			if !errors.Is(err, ErrUnsupportedKind) {
				t.Fatalf("New with %s = %v, want ErrUnsupportedKind", k, err)
			}
			for _, part := range []string{k.String(), backendName, runtime.GOOS} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not name %q", err, part)
				}
			}
		})
	}
}

func TestDefaultKindsStayCreateModifyDelete(t *testing.T) {
	t.Parallel()
	w, err := New(WithBaseDir(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if w.wanted != defaultKinds {
		t.Fatalf("default kinds are %08b, want create, modify and delete", w.wanted)
	}
}

type fileAction struct {
	name string
	act  func(t *testing.T, path string)
	want kindSet
}

func chmodFile(t *testing.T, path string) {
	t.Helper()
	if err := os.Chmod(path, readOnlyPerm); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, path string) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, accessedBytes)
	_, _ = f.Read(buf)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func writeFile(t *testing.T, path string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("more"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

var fileActions = []fileAction{
	{name: "chmod", act: chmodFile, want: 1 << Attrib},
	{name: "read and close", act: readFile, want: 1<<Open | 1<<CloseNoWrite},
	{name: "write and close", act: writeFile, want: 1<<Open | 1<<Modify | 1<<CloseWrite},
}

func flushedKinds(t *testing.T, w *Watcher, path string) kindSet {
	t.Helper()
	var got kindSet
	if err := w.Flush(func(ev Event) {
		if samePath(ev.Path, path) {
			got |= 1 << ev.Kind
		}
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestFileKinds(t *testing.T) {
	if !exactFlush {
		t.Skip("Flush is not exact on this platform")
	}
	asked := []struct {
		name  string
		kinds kindSet
	}{
		{name: "every kind", kinds: everyKind},
		{name: "modify only", kinds: 1 << Modify},
		{name: "attrib only", kinds: 1 << Attrib},
		{name: "access only", kinds: 1<<Open | 1<<CloseWrite | 1<<CloseNoWrite},
	}
	patterns := []struct {
		name    string
		pattern func(dir, file string) string
	}{
		{name: "glob", pattern: func(dir, _ string) string { return Literal(dir) + "/*" }},
		{name: "literal file", pattern: func(_, file string) string { return Literal(file) }},
	}
	for _, kinds := range asked {
		for _, pattern := range patterns {
			for _, action := range fileActions {
				t.Run(kinds.name+"/"+pattern.name+"/"+action.name, func(t *testing.T) {
					t.Parallel()
					requested := kinds.kinds & supportedKinds
					if requested == 0 {
						t.Skipf("the %s backend reports none of these kinds", backendName)
					}
					dir := t.TempDir()
					file := filepath.Join(dir, "f")
					if err := os.WriteFile(file, []byte("content"), testFilePerm); err != nil {
						t.Fatal(err)
					}
					w, err := New(WithFlushOnly(), WithKinds(requested.list()...), WithPaths(pattern.pattern(dir, file)))
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = w.Close() }()
					action.act(t, file)
					want := action.want & requested
					if got := flushedKinds(t, w, file); got != want {
						t.Fatalf("%s reported %s, want %s", action.name, kindNames(got), kindNames(want))
					}
				})
			}
		}
	}
}

func chmodDir(t *testing.T, path string, perm os.FileMode) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no permission bits on directories")
	}
	if err := os.Chmod(path, perm); err != nil {
		t.Fatal(err)
	}
}

func TestDirectoryKinds(t *testing.T) {
	if !exactFlush {
		t.Skip("Flush is not exact on this platform")
	}
	if !supportedKinds.has(Attrib) {
		t.Skipf("the %s backend does not report attribute changes", backendName)
	}
	for _, tc := range []struct {
		name string
		act  func(t *testing.T, path string)
		want kindSet
	}{
		{name: "chmod", act: func(t *testing.T, path string) {
			t.Helper()
			chmodDir(t, path, readOnlyPerm|0o111)
		}, want: 1 << Attrib},
		{name: "list", act: func(t *testing.T, path string) {
			t.Helper()
			if _, err := os.ReadDir(path); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			sub := filepath.Join(dir, "sub")
			if err := os.Mkdir(sub, testDirPerm); err != nil {
				t.Fatal(err)
			}
			w, err := New(WithFlushOnly(), WithKinds(supportedKinds.list()...), WithPaths(Literal(dir)+"/*"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = w.Close() }()
			tc.act(t, sub)
			if got := flushedKinds(t, w, sub); got != tc.want {
				t.Fatalf("%s reported %s, want %s", tc.name, kindNames(got), kindNames(tc.want))
			}
		})
	}
}

func TestDirectoryAttribFollowsPatterns(t *testing.T) {
	if !exactFlush {
		t.Skip("Flush is not exact on this platform")
	}
	if !supportedKinds.has(Attrib) {
		t.Skipf("the %s backend does not report attribute changes", backendName)
	}
	mkdir := func(t *testing.T, path string) {
		t.Helper()
		if err := os.Mkdir(path, testDirPerm); err != nil {
			t.Fatal(err)
		}
	}
	entries := func(dir string) string { return Literal(dir) + "/*" }
	expectCreate := func(t *testing.T, w *Watcher, path string, want kindSet) {
		t.Helper()
		if err := os.WriteFile(path, nil, testFilePerm); err != nil {
			t.Fatal(err)
		}
		if got := flushedKinds(t, w, path); got != want {
			t.Fatalf("creating %s reported %s, want %s", path, kindNames(got), kindNames(want))
		}
	}
	for _, tc := range []struct {
		name    string
		pattern func(dir string) string
		prepare func(t *testing.T, w *Watcher, dir, sub string)
		want    kindSet
	}{
		{
			name:    "directory created while watching",
			pattern: entries,
			prepare: func(t *testing.T, _ *Watcher, _, sub string) {
				t.Helper()
				if err := os.Remove(sub); err != nil {
					t.Fatal(err)
				}
				mkdir(t, sub)
			},
			want: 1 << Attrib,
		},
		{
			name:    "pattern added to a watched directory",
			pattern: func(dir string) string { return Literal(dir) + "/*.go" },
			prepare: func(t *testing.T, w *Watcher, dir, _ string) {
				t.Helper()
				if err := w.Add(entries(dir)); err != nil {
					t.Fatal(err)
				}
			},
			want: 1 << Attrib,
		},
		{
			name:    "pattern below the directory added and removed",
			pattern: entries,
			prepare: func(t *testing.T, w *Watcher, _, sub string) {
				t.Helper()
				for _, name := range []string{"first", "second"} {
					if err := w.Add(entries(sub)); err != nil {
						t.Fatal(err)
					}
					expectCreate(t, w, filepath.Join(sub, name), 1<<Create)
					if err := w.Remove(entries(sub)); err != nil {
						t.Fatal(err)
					}
					expectCreate(t, w, filepath.Join(sub, name+" unwatched"), 0)
				}
			},
			want: 1 << Attrib,
		},
		{
			name:    "pattern matching the directory removed",
			pattern: func(dir string) string { return Literal(dir) + "/*.go" },
			prepare: func(t *testing.T, w *Watcher, dir, _ string) {
				t.Helper()
				if err := w.Add(entries(dir)); err != nil {
					t.Fatal(err)
				}
				if err := w.Remove(entries(dir)); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			sub := filepath.Join(dir, "sub")
			mkdir(t, sub)
			w, err := New(WithFlushOnly(), WithKinds(Create, Delete, Attrib), WithPaths(tc.pattern(dir)))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = w.Close() }()
			tc.prepare(t, w, dir, sub)
			flushedKinds(t, w, sub)
			chmodDir(t, sub, 0o700)
			if got := flushedKinds(t, w, sub); got != tc.want {
				t.Fatalf("chmod reported %s, want %s", kindNames(got), kindNames(tc.want))
			}
		})
	}
}

func (s kindSet) list() []EventKind {
	var kinds []EventKind
	for k := range s.each {
		kinds = append(kinds, k)
	}
	return kinds
}

func kindNames(s kindSet) string {
	var names []string
	for k := range s.each {
		names = append(names, k.String())
	}
	return "[" + strings.Join(names, " ") + "]"
}

func TestRenameKinds(t *testing.T) {
	if !exactFlush {
		t.Skip("Flush is not exact on this platform")
	}
	if !supportedKinds.has(MoveIn) {
		t.Skipf("the %s backend cannot tell renames", backendName)
	}
	const (
		arrivals   = kindSet(1<<Create | 1<<MoveIn)
		departures = kindSet(1<<Delete | 1<<MoveOut)
	)
	asked := []struct {
		name  string
		kinds kindSet
	}{
		{name: "default"},
		{name: "entries and renames", kinds: entryKinds | renameKinds},
		{name: "move-in only", kinds: 1 << MoveIn},
		{name: "move-out only", kinds: 1 << MoveOut},
	}
	write := func(t *testing.T, path string) {
		t.Helper()
		if err := os.WriteFile(path, []byte("content"), testFilePerm); err != nil {
			t.Fatal(err)
		}
	}
	rename := func(t *testing.T, from, to string) {
		t.Helper()
		if err := os.Rename(from, to); err != nil {
			t.Fatal(err)
		}
	}
	for _, action := range []struct {
		name     string
		setup    func(t *testing.T, target, temp string)
		act      func(t *testing.T, target, temp string)
		compared kindSet
		want     [4]kindSet
	}{
		{
			name:     "create",
			act:      func(t *testing.T, target, _ string) { t.Helper(); write(t, target) },
			compared: arrivals,
			want:     [4]kindSet{1 << Create, 1 << Create, 0, 0},
		},
		{
			name:     "rename into place",
			setup:    func(t *testing.T, _, temp string) { t.Helper(); write(t, temp) },
			act:      func(t *testing.T, target, temp string) { t.Helper(); rename(t, temp, target) },
			compared: arrivals,
			want:     [4]kindSet{1 << Create, 1 << MoveIn, 1 << MoveIn, 0},
		},
		{
			name:     "rename over the target",
			setup:    func(t *testing.T, target, temp string) { t.Helper(); write(t, target); write(t, temp) },
			act:      func(t *testing.T, target, temp string) { t.Helper(); rename(t, temp, target) },
			compared: arrivals,
			want:     [4]kindSet{1 << Create, 1 << MoveIn, 1 << MoveIn, 0},
		},
		{
			name:  "remove",
			setup: func(t *testing.T, target, _ string) { t.Helper(); write(t, target) },
			act: func(t *testing.T, target, _ string) {
				t.Helper()
				if err := os.Remove(target); err != nil {
					t.Fatal(err)
				}
			},
			compared: departures,
			want:     [4]kindSet{1 << Delete, 1 << Delete, 0, 0},
		},
		{
			name:     "rename away",
			setup:    func(t *testing.T, target, _ string) { t.Helper(); write(t, target) },
			act:      func(t *testing.T, target, temp string) { t.Helper(); rename(t, target, temp) },
			compared: departures,
			want:     [4]kindSet{1 << Delete, 1 << MoveOut, 0, 1 << MoveOut},
		},
	} {
		for i, kinds := range asked {
			t.Run(action.name+"/"+kinds.name, func(t *testing.T) {
				t.Parallel()
				dir := t.TempDir()
				target, temp := filepath.Join(dir, "f"), filepath.Join(dir, "f.tmp")
				if action.setup != nil {
					action.setup(t, target, temp)
				}
				opts := []Option{WithFlushOnly(), WithPaths(Literal(target))}
				if kinds.kinds != 0 {
					opts = append(opts, WithKinds(kinds.kinds.list()...))
				}
				w, err := New(opts...)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = w.Close() }()
				action.act(t, target, temp)
				if got := flushedKinds(t, w, target) & action.compared; got != action.want[i] {
					t.Fatalf("reported %s, want %s", kindNames(got), kindNames(action.want[i]))
				}
			})
		}
	}
}

func TestRenamedDirectoryContentsAreCreated(t *testing.T) {
	if !exactFlush {
		t.Skip("Flush is not exact on this platform")
	}
	if !supportedKinds.has(MoveIn) {
		t.Skipf("the %s backend cannot tell renames", backendName)
	}
	dir := t.TempDir()
	staged := filepath.Join(dir, "staged")
	if err := os.Mkdir(staged, testDirPerm); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staged, "f"), nil, testFilePerm); err != nil {
		t.Fatal(err)
	}
	w, err := New(WithFlushOnly(), WithKinds(entryKinds.list()...), WithKinds(renameKinds.list()...), WithPaths(Literal(dir)+"/**"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	placed := filepath.Join(dir, "placed")
	if err := os.Rename(staged, placed); err != nil {
		t.Fatal(err)
	}
	got := map[string]kindSet{}
	if err := w.Flush(func(ev Event) { got[filepath.Clean(ev.Path)] |= 1 << ev.Kind }); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]kindSet{
		staged:                     1 << MoveOut,
		placed:                     1 << MoveIn,
		filepath.Join(placed, "f"): 1 << Create,
	} {
		if got[path] != want {
			t.Errorf("%s reported %s, want %s", path, kindNames(got[path]), kindNames(want))
		}
	}
}
