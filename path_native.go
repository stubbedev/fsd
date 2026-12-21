//go:build fsd_poll || !(windows || darwin)

package fsd

type rootEntry struct {
	prune   pruneFunc
	subtree bool
}

type rootSet map[string]rootEntry
