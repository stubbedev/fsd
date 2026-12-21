//go:build windows

package fsd

import (
	"unicode"
	"unicode/utf8"
)

const (
	isWindows       = true
	asciiCaseOffset = asciiLowerA - asciiUpperA
)

func foldRune(r rune) rune {
	if r >= utf8.RuneSelf {
		return unicode.ToLower(r)
	}
	if r >= asciiUpperA && r <= asciiUpperZ {
		return r + asciiCaseOffset
	}
	return r
}
