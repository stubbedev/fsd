//go:build !fsd_poll && (linux || freebsd || openbsd || netbsd || dragonfly || (darwin && !cgo))

package fsd

func (r rootSet) pruneFor(path string) (pruneFunc, bool) {
	for root, prune := range r {
		if isPathUnder(root, path) {
			return prune, true
		}
	}
	return nil, false
}
