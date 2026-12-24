package fsd

import (
	"errors"
	"fmt"
	"time"
)

const (
	eventCreateName       = "create"
	eventModifyName       = "modify"
	eventDeleteName       = "delete"
	eventAttribName       = "attrib"
	eventOpenName         = "open"
	eventCloseWriteName   = "close-write"
	eventCloseNoWriteName = "close-nowrite"
	eventMoveInName       = "move-in"
	eventMoveOutName      = "move-out"
	eventUnknown          = "unknown"
)

type EventKind uint8

const (
	Create EventKind = iota + 1
	Modify
	Delete
	Attrib
	Open
	CloseWrite
	CloseNoWrite
	MoveIn
	MoveOut
)

const lastKind = MoveOut

var kindFallback = [lastKind + 1]EventKind{MoveIn: Create, MoveOut: Delete}

func (k EventKind) String() string {
	switch k {
	case Create:
		return eventCreateName
	case Modify:
		return eventModifyName
	case Delete:
		return eventDeleteName
	case Attrib:
		return eventAttribName
	case Open:
		return eventOpenName
	case CloseWrite:
		return eventCloseWriteName
	case CloseNoWrite:
		return eventCloseNoWriteName
	case MoveIn:
		return eventMoveInName
	case MoveOut:
		return eventMoveOutName
	default:
		return eventUnknown
	}
}

type kindSet uint16

const (
	defaultKinds = kindSet(1<<Create | 1<<Modify | 1<<Delete)
	entryKinds   = kindSet(1<<Create | 1<<Delete)
	renameKinds  = kindSet(1<<MoveIn | 1<<MoveOut)
	fileKinds    = kindSet(1<<Modify | 1<<Attrib | 1<<Open | 1<<CloseWrite | 1<<CloseNoWrite)
	dirKinds     = entryKinds | renameKinds | 1<<Attrib
)

func (s kindSet) reportedAs() [lastKind + 1]EventKind {
	var as [lastKind + 1]EventKind
	for k := Create; k <= lastKind; k++ {
		as[k] = k
		if fallback := kindFallback[k]; fallback != 0 && !s.has(k) {
			as[k] = fallback
		}
	}
	return as
}

func (s kindSet) has(k EventKind) bool { return s&(1<<k) != 0 }

func (s kindSet) reportable(isDir bool) kindSet {
	if isDir {
		return s & dirKinds
	}
	return s
}

func (s kindSet) each(yield func(EventKind) bool) {
	for k := Create; k <= lastKind; k++ {
		if s.has(k) && !yield(k) {
			return
		}
	}
}

type Event struct {
	Kind  EventKind
	Path  string
	IsDir bool
	Time  time.Time
}

const (
	errClosedMsg          = "fsd: watcher is closed"
	errOverflowMsg        = "fsd: kernel event queue overflowed"
	errUnsupportedKindMsg = "fsd: event kind not supported"
	errDroppedMsg         = "fsd: %d errors dropped because Errors() was not drained"
	errKindUnsupportedMsg = "%s events with the %s backend on %s: %w"
)

var (
	ErrClosed          = errors.New(errClosedMsg)
	ErrOverflow        = errors.New(errOverflowMsg)
	ErrUnsupportedKind = errors.New(errUnsupportedKindMsg)
)

type DroppedErrorsError struct {
	Count uint64
}

func (e *DroppedErrorsError) Error() string { return fmt.Sprintf(errDroppedMsg, e.Count) }
