//go:build !fsd_poll && (linux || freebsd || openbsd || netbsd || dragonfly)

package fsd

import "path/filepath"

func (r rootSet) pruneFor(path string) (pruneFunc, bool) {
	for root, entry := range r {
		if isPathUnder(root, path) {
			return entry.prune, true
		}
	}
	return nil, false
}

func (r rootSet) ownedElsewhere(path, except string) bool {
	for root := range r {
		if root != except && isPathUnder(root, path) {
			return true
		}
	}
	return false
}

func (r watchRegion) dir() string {
	if r.kind == regionFile {
		return filepath.Dir(r.path)
	}
	return r.path
}
