//go:build !windows

package fsd

import "os"

const isWindows = false

func openDir(path string) (*os.File, error) {
	return os.Open(path) //nolint:gosec // path lies under a watched root
}

type resolvedRoot struct{}

func (resolvedRoot) redirects(root, path string) bool { return redirectedBetween(root, path) }

func isShortName(string) bool { return false }

func foldRune(r rune) rune { return r }
