//go:build windows

package fsd

import (
	"strings"
	"unicode/utf8"
)

const isWindows = true

func foldRune(r rune) rune {
	if r < utf8.RuneSelf {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}
	lower := strings.ToLower(string(r))
	if lower == "" {
		return r
	}
	decoded, _ := utf8.DecodeRuneInString(lower)
	return decoded
}
