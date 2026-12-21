package fsd

import (
	"errors"
	"time"
)

const (
	eventCreateName = "create"
	eventModifyName = "modify"
	eventDeleteName = "delete"
	eventUnknown    = "unknown"
)

type EventKind uint8

const (
	Create EventKind = iota + 1
	Modify
	Delete
)

func (k EventKind) String() string {
	switch k {
	case Create:
		return eventCreateName
	case Modify:
		return eventModifyName
	case Delete:
		return eventDeleteName
	default:
		return eventUnknown
	}
}

type Event struct {
	Kind  EventKind
	Path  string
	IsDir bool
	Time  time.Time
}

const (
	errClosedMsg   = "fsd: watcher is closed"
	errOverflowMsg = "fsd: kernel event queue overflowed"
)

var (
	ErrClosed   = errors.New(errClosedMsg)
	ErrOverflow = errors.New(errOverflowMsg)
)
