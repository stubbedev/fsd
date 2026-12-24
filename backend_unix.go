//go:build !fsd_poll && (linux || freebsd || openbsd || netbsd || dragonfly)

package fsd

import (
	"errors"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func gone(err error) bool {
	return errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR)
}

func (r rootSet) pruneFor(path string) (pruneFunc, bool) {
	entry, ok := r.above(path, "")
	return entry.prune, ok
}

func (r rootSet) ownedElsewhere(path, except string) bool {
	_, ok := r.above(path, except)
	return ok
}

func (r rootSet) above(path, except string) (rootEntry, bool) {
	for {
		if entry, ok := r[path]; ok && path != except {
			return entry, true
		}
		parent := filepath.Dir(path)
		if parent == path {
			return rootEntry{}, false
		}
		path = parent
	}
}

func (r watchRegion) dir() string {
	if r.kind == regionFile {
		return filepath.Dir(r.path)
	}
	return r.path
}
