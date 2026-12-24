//go:build linux && !fsd_poll

package fsd

import (
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

func BenchmarkAccessEvents(b *testing.B) {
	for _, tc := range []struct {
		name    string
		pattern func(dir, file string) string
	}{
		{name: "glob", pattern: globIn},
		{name: "literal", pattern: literalFile},
	} {
		b.Run(tc.name, func(b *testing.B) { benchmarkAccess(b, tc.pattern) })
	}
}

func benchmarkAccess(b *testing.B, pattern func(dir, file string) string) {
	w, path := flushOnlyFile(b, pattern, Open, CloseWrite, CloseNoWrite)
	name, err := unix.BytePtrFromString(path)
	if err != nil {
		b.Fatal(err)
	}
	cwd := unix.AT_FDCWD
	seen := 0
	count := func(Event) { seen++ }
	b.ReportAllocs()
	for b.Loop() {
		fd, _, errno := unix.Syscall6(unix.SYS_OPENAT, uintptr(cwd), uintptr(unsafe.Pointer(name)), unix.O_RDONLY|unix.O_CLOEXEC, 0, 0, 0)
		if errno != 0 {
			b.Fatal(errno)
		}
		if err := unix.Close(int(fd)); err != nil {
			b.Fatal(err)
		}
		if err := w.Flush(count); err != nil {
			b.Fatal(err)
		}
	}
	if seen == 0 {
		b.Fatal("no access event")
	}
}

func BenchmarkRenameEvents(b *testing.B) {
	for _, tc := range []struct {
		name  string
		kinds []EventKind
	}{
		{name: "create and delete", kinds: []EventKind{Create, Delete}},
		{name: "move-in and move-out", kinds: []EventKind{MoveIn, MoveOut}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			w, path := flushOnlyFile(b, globIn, tc.kinds...)
			names := [2]*byte{}
			for i, p := range []string{path, path + ".tmp"} {
				var err error
				if names[i], err = unix.BytePtrFromString(p); err != nil {
					b.Fatal(err)
				}
			}
			cwd := unix.AT_FDCWD
			seen := 0
			count := func(Event) { seen++ }
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				from, to := names[i%2], names[(i+1)%2]
				if _, _, errno := unix.Syscall6(unix.SYS_RENAMEAT2, uintptr(cwd), uintptr(unsafe.Pointer(from)), uintptr(cwd), uintptr(unsafe.Pointer(to)), 0, 0); errno != 0 {
					b.Fatal(errno)
				}
				if err := w.Flush(count); err != nil {
					b.Fatal(err)
				}
			}
			if seen == 0 {
				b.Fatal("no rename event")
			}
		})
	}
}
