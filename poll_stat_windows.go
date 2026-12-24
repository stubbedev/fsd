//go:build fsd_poll

package fsd

import (
	"io/fs"
	"syscall"
)

type pollOwner struct{}

func pollStat(info fs.FileInfo) pollMeta {
	attrs, _ := info.Sys().(*syscall.Win32FileAttributeData)
	return pollMeta{mode: uint64(attrs.FileAttributes &^ syscall.FILE_ATTRIBUTE_ARCHIVE)}
}
