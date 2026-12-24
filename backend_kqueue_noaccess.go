//go:build !fsd_poll && (openbsd || dragonfly)

package fsd

const (
	kqueueOpenNote       = 0
	kqueueCloseNote      = 0
	kqueueCloseWriteNote = 0
)
