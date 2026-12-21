//go:build !fsd_poll && (freebsd || openbsd || dragonfly || (darwin && !cgo))

package fsd

import "golang.org/x/sys/unix"

const kqueueReceiptFlag = unix.EV_RECEIPT

func kqueueRegister(kq int, changes, receipts []unix.Kevent_t) {
	n, err := unix.Kevent(kq, changes, receipts[:len(changes)], nil)
	if err != nil {
		errno := kqueueErrno(err)
		for i := range changes {
			changes[i].Data = errno
		}
		return
	}
	for i := range changes {
		changes[i].Data = 0
	}
	for _, receipt := range receipts[:n] {
		if receipt.Flags&unix.EV_ERROR == 0 || receipt.Data == 0 {
			continue
		}
		for i := range changes {
			if changes[i].Ident == receipt.Ident {
				changes[i].Data = receipt.Data
				break
			}
		}
	}
}
