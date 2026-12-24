package fsd

import (
	"io/fs"
	"syscall"
	"time"
)

type pollOwner struct{ uid, gid uint32 }

func pollStat(info fs.FileInfo) pollMeta {
	st, _ := info.Sys().(*syscall.Stat_t)
	return pollMeta{
		mode:   uint64(st.Mode),
		links:  uint64(st.Nlink),
		owner:  pollOwner{uid: st.Uid, gid: st.Gid},
		change: st.Ctime*int64(time.Second) + st.CtimeNsec,
	}
}
