//go:build !windows

package fsd

const isWindows = false

func foldRune(r rune) rune { return r }
