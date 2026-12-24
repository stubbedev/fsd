//go:build fsd_poll && (darwin || freebsd || netbsd)

package fsd

import "syscall"

func statChange(st *syscall.Stat_t) int64 { return st.Ctimespec.Nano() }
