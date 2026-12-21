//go:build darwin && !cgo && !fsd_poll

package fsd

import "golang.org/x/sys/unix"

const kqueueOpenFlags = unix.O_EVTONLY | unix.O_CLOEXEC
