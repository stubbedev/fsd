//go:build !fsd_poll && (freebsd || openbsd || netbsd || dragonfly)

package fsd

import "golang.org/x/sys/unix"

const kqueueOpenFlags = unix.O_RDONLY | unix.O_CLOEXEC
