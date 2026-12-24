package fsd

import (
	"fmt"
	"runtime"
)

const (
	defaultErrorBuffer = 64
	backendEventBuffer = 64
	errWatchRootMsg    = "watch %q: %w"
)

type eventScope uint8

const (
	scopeEntry eventScope = iota
	scopeRootGone
	scopeRootLost
)

type rawEvent struct {
	path  string
	kind  EventKind
	isDir bool
	scope eventScope
}

type pruneFunc func(dir string) bool

type kernelHints interface {
	kinds() kindSet
	watchesChildren(dir string) bool
	eachLiteralFile(dir string, fn func(name string))
	watchesFile(path string) bool
	accepts(kind EventKind, path string) bool
	acceptsFile(path string) bool
	flushOnly() bool
}

func checkKinds(kinds kindSet) error {
	for k := range (kinds &^ supportedKinds).each {
		return fmt.Errorf(errKindUnsupportedMsg, k, backendName, runtime.GOOS, ErrUnsupportedKind)
	}
	return nil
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
	watch(roots []watchRoot, prune pruneFunc) error
	extend(root watchRoot, prune pruneFunc, regions []watchRegion) error
	unwatch(roots []string)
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

func (bt *batch) addKinds(path string, kinds kindSet, isDir bool) {
	for k := range kinds.reportable(isDir).each {
		bt.add(path, k, isDir)
	}
}

func (bt *batch) addRootDeletion(root string, scope eventScope) {
	bt.events = append(bt.events, rawEvent{path: root, kind: Delete, isDir: true, scope: scope})
}

func (bt *batch) fail(err error) {
	bt.errs = append(bt.errs, err)
}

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
