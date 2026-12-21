package fsd

import (
	"errors"
	"fmt"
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

type kindSet uint8

const allKinds = kindSet(1<<Create | 1<<Modify | 1<<Delete)

func (s kindSet) has(k EventKind) bool { return s&(1<<k) != 0 }

type Event struct {
	Kind  EventKind
	Path  string
	IsDir bool
	Time  time.Time
}

const (
	errClosedMsg   = "fsd: watcher is closed"
	errOverflowMsg = "fsd: kernel event queue overflowed"
	errDroppedMsg  = "fsd: %d errors dropped because Errors() was not drained"
)

var (
	ErrClosed   = errors.New(errClosedMsg)
	ErrOverflow = errors.New(errOverflowMsg)
)

type DroppedErrorsError struct {
	Count uint64
}

func (e *DroppedErrorsError) Error() string { return fmt.Sprintf(errDroppedMsg, e.Count) }
