//go:build !fsd_poll

package fsd

import "golang.org/x/sys/unix"

const (
	kqueueOpenNote       = unix.NOTE_OPEN
	kqueueCloseNote      = unix.NOTE_CLOSE
	kqueueCloseWriteNote = unix.NOTE_CLOSE_WRITE
)
