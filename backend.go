package fsd

import "fmt"

const (
	defaultErrorBuffer = 64
	backendEventBuffer = 64
	errRootLostMsg     = "fsd: watched directory %q is gone"
)

type rawEvent struct {
	path  string
	kind  EventKind
	isDir bool
}

type pruneFunc func(dir string) bool

type kernelHints interface {
	modifiesChildren(dir string) bool
	eachLiteralFile(dir string, fn func(name string))
	watchesFile(path string) bool
	reportsModify() bool
	accepts(kind EventKind, path string) bool
	flushOnly() bool
}

type regionKind uint8

const (
	regionDir regionKind = iota
	regionTree
	regionFile
)

type watchRegion struct {
	path string
	kind regionKind
}

type backend interface {
	watch(root watchRoot, prune pruneFunc) error
	extend(root watchRoot, prune pruneFunc, regions []watchRegion) error
	unwatch(root string)
	flush() error
	events() <-chan rawEvent
	errors() <-chan error
	close() error
}

type batch struct {
	accepts func(kind EventKind, path string) bool
	events  []rawEvent
	errs    []error
}

func (bt *batch) add(path string, kind EventKind, isDir bool) {
	if bt.accepts(kind, path) {
		bt.events = append(bt.events, rawEvent{path: path, kind: kind, isDir: isDir})
	}
}

func (bt *batch) fail(err error) {
	bt.errs = append(bt.errs, err)
}

type rootLostError struct {
	root string
}

func (e *rootLostError) Error() string { return fmt.Sprintf(errRootLostMsg, e.root) }

type sink struct {
	out  chan rawEvent
	errs chan error
	done chan struct{}
}

func newSink() sink {
	return sink{
		out:  make(chan rawEvent, backendEventBuffer),
		errs: make(chan error, defaultErrorBuffer),
		done: make(chan struct{}),
	}
}

func (s *sink) events() <-chan rawEvent { return s.out }

func (s *sink) errors() <-chan error { return s.errs }

func (s *sink) reportError(err error) bool {
	select {
	case s.errs <- err:
		return true
	case <-s.done:
		return false
	}
}

func (s *sink) emit(ev rawEvent) bool {
	select {
	case s.out <- ev:
		return true
	case <-s.done:
		return false
	}
}

func (s *sink) deliver(bt *batch) bool {
	defer bt.reset()
	for _, err := range bt.errs {
		if !s.reportError(err) {
			return false
		}
	}
	for _, ev := range bt.events {
		if !s.emit(ev) {
			return false
		}
	}
	return true
}

func (bt *batch) reset() {
	clear(bt.events)
	clear(bt.errs)
	bt.events = bt.events[:0]
	bt.errs = bt.errs[:0]
}
