package fsd

import (
	"io/fs"
	"syscall"
)

type pollOwner struct{}

func pollStat(info fs.FileInfo) pollMeta {
	st, _ := info.Sys().(*syscall.Stat_t)
	return pollMeta{mode: uint64(st.Mode), links: st.Nlink, change: int64(st.Ctime)}
}
