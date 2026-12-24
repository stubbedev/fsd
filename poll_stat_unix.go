//go:build unix && (fsd_poll || !(linux || windows || darwin || freebsd || openbsd || netbsd || dragonfly))

package fsd

import (
	"io/fs"
	"syscall"
)

type pollOwner struct{ uid, gid uint32 }

func pollStat(info fs.FileInfo) pollMeta {
	st, _ := info.Sys().(*syscall.Stat_t)
	return pollMeta{
		mode:   widen(st.Mode),
		links:  widen(st.Nlink),
		owner:  pollOwner{uid: st.Uid, gid: st.Gid},
		change: statChange(st),
	}
}

func widen[T ~int16 | ~uint16 | ~uint32 | ~uint64](v T) uint64 { return uint64(v) }
