//go:build darwin

package fsd

import "golang.org/x/sys/unix"

const kqueueOpenFlags = unix.O_EVTONLY | unix.O_CLOEXEC
