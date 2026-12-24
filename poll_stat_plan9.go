package fsd

import (
	"io/fs"
	"syscall"
)

type pollOwner struct{ uid, gid string }

func pollStat(info fs.FileInfo) pollMeta {
	d, _ := info.Sys().(*syscall.Dir)
	return pollMeta{mode: uint64(d.Mode), owner: pollOwner{uid: d.Uid, gid: d.Gid}}
}
