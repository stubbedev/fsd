//go:build windows

package fsd

import (
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sys/windows"
)

const (
	isWindows       = true
	asciiCaseOffset = asciiLowerA - asciiUpperA
	shortNameMark   = '~'
)

func isShortName(path string) bool {
	base := filepath.Base(path)
	if strings.IndexByte(base, shortNameMark) < 0 {
		return false
	}
	short, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return false
	}
	long := make([]uint16, windows.MAX_LONG_PATH)
	n, err := windows.GetLongPathName(short, &long[0], windows.MAX_LONG_PATH)
	return err == nil && !strings.EqualFold(filepath.Base(windows.UTF16ToString(long[:n])), base)
}

func foldRune(r rune) rune {
	if r >= utf8.RuneSelf {
		return unicode.ToLower(r)
	}
	if r >= asciiUpperA && r <= asciiUpperZ {
		return r + asciiCaseOffset
	}
	return r
}
