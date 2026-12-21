package fsd

const (
	defaultErrorBuffer = 64
	backendEventBuffer = 1024
)

type rawEvent struct {
	path  string
	kind  EventKind
	isDir bool
}

type pruneFunc func(dir string) bool

type backend interface {
	watch(root string, prune pruneFunc) error
	refresh(root string, prune pruneFunc) error
	unwatch(root string) error
	events() <-chan rawEvent
	errors() <-chan error
	close() error
}
