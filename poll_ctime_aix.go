package fsd

import (
	"syscall"
	"time"
)

func statChange(st *syscall.Stat_t) int64 {
	return st.Ctim.Sec*int64(time.Second) + int64(st.Ctim.Nsec)
}
