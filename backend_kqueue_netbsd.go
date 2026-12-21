//go:build netbsd && !fsd_poll

package fsd

import "golang.org/x/sys/unix"

const kqueueReceiptFlag = 0

func kqueueRegister(kq int, changes, _ []unix.Kevent_t) {
	for i := range changes {
		changes[i].Data = 0
		if _, err := unix.Kevent(kq, changes[i:i+1], nil, nil); err != nil {
			changes[i].Data = kqueueErrno(err)
		}
	}
}
