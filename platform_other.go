//go:build !windows

package fsd

const isWindows = false

func isShortName(string) bool { return false }

func foldRune(r rune) rune { return r }
