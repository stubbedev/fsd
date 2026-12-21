package fsd

import (
	"os"
	"strings"
)

const (
	pathSeparator      = string(os.PathSeparator)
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

func joinPath(dir, name string) string {
	if len(name) == 0 {
		return dir
	}
	var sb strings.Builder
	sb.Grow(len(dir) + len(name) + 1)
	sb.WriteString(dir)
	if len(dir) > 0 && dir[len(dir)-1] != pathSeparator[0] {
		sb.WriteByte(pathSeparator[0])
	}
	sb.WriteString(name)
	return sb.String()
}

func isPathUnder(root, path string) bool {
	if path == root {
		return true
	}
	if root == pathSeparator {
		return true
	}
	if strings.HasSuffix(root, pathSeparator) {
		return strings.HasPrefix(path, root)
	}
	return strings.HasPrefix(path, root+pathSeparator)
}
