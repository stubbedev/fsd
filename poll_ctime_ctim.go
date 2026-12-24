//go:build (fsd_poll && (linux || openbsd || dragonfly)) || solaris

package fsd

import "syscall"

func statChange(st *syscall.Stat_t) int64 { return st.Ctim.Nano() }
