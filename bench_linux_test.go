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
