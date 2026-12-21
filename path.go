package fsd

import (
	"os"
	"strings"
)

const pathSep = os.PathSeparator

func joinPath(dir, name string) string {
	if len(name) == 0 {
		return dir
	}
	var sb strings.Builder
	sb.Grow(len(dir) + len(name) + 1)
	sb.WriteString(dir)
	if len(dir) > 0 && dir[len(dir)-1] != pathSep {
		sb.WriteByte(pathSep)
	}
	sb.WriteString(name)
	return sb.String()
}

func samePath(a, b string) bool {
	if isWindows {
		return strings.EqualFold(a, b)
	}
	return a == b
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

func isPathUnder(root, path string) bool {
	_, ok := relUnder(root, path, pathSep)
	return ok
}
