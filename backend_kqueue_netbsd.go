//go:build netbsd && !fsd_poll

package fsd

import "golang.org/x/sys/unix"

const kqueueReceiptFlag = 0

// NOTE_OPEN, NOTE_CLOSE and NOTE_CLOSE_WRITE from NetBSD 10's sys/event.h; golang.org/x/sys does not name them for netbsd.
const (
	kqueueOpenNote       = 0x80
	kqueueCloseNote      = 0x100
	kqueueCloseWriteNote = 0x200
)

func kqueueRegister(kq int, changes, _ []unix.Kevent_t) {
	for i := range changes {
		changes[i].Data = 0
		if _, err := unix.Kevent(kq, changes[i:i+1], nil, nil); err != nil {
			changes[i].Data = kqueueErrno(err)
		}
	}
}
