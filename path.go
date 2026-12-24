package fsd

import (
	"os"
	"path/filepath"
	"strings"
)

const pathSep = os.PathSeparator

func samePath(a, b string) bool {
	if isWindows {
		return strings.EqualFold(a, b)
	}
	return a == b
}

func isPathUnder(root, path string) bool {
	_, ok := relUnder(root, path, pathSep)
	return ok
}

func relUnder(root, path string, sep byte) (string, bool) {
	if len(path) < len(root) || !samePath(path[:len(root)], root) {
		return "", false
	}
	rest := path[len(root):]
	switch {
	case rest == "":
		return "", true
	case root != "" && root[len(root)-1] == sep:
		return rest, true
	case rest[0] == sep:
		return rest[1:], true
	default:
		return "", false
	}
}

func anyAncestor(path string, match func(dir string) bool) bool {
	for dir := filepath.Dir(path); dir != path; path, dir = dir, filepath.Dir(dir) {
		if match(dir) {
			return true
		}
	}
	return false
}

func joinPath(dir, name string) string {
	switch {
	case name == "":
		return dir
	case dir[len(dir)-1] == pathSep:
		return dir + name
	default:
		return dir + string(pathSep) + name
	}
}
