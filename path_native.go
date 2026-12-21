//go:build fsd_poll || !(windows || darwin)

package fsd

type rootSet map[string]pruneFunc

func isPathUnder(root, path string) bool {
	_, ok := relUnder(root, path, pathSep)
	return ok
}
