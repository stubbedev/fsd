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
	everyKind     = defaultKinds | 1<<Attrib | 1<<Open | 1<<CloseWrite | 1<<CloseNoWrite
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
	case "kqueue":
		if runtime.GOOS == "freebsd" || runtime.GOOS == "netbsd" {
			return everyKind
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
			if err := os.Chmod(path, readOnlyPerm|0o111); err != nil {
				t.Fatal(err)
			}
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
			if runtime.GOOS == "windows" && tc.name == "chmod" {
				t.Skip("Windows has no permission bits on directories")
			}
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
