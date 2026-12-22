//go:build windows

package fsd

import (
	"os"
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
	openDirOp       = "open"
	winShareAll     = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE
)

func openDir(path string) (*os.File, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, &os.PathError{Op: openDirOp, Path: path, Err: err}
	}
	handle, err := windows.CreateFile(name, windows.FILE_LIST_DIRECTORY|windows.SYNCHRONIZE, winShareAll, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return nil, &os.PathError{Op: openDirOp, Path: path, Err: err}
	}
	return os.NewFile(uintptr(handle), path), nil
}

func isShortName(path string) bool {
	base := filepath.Base(path)
	if !strings.ContainsRune(base, shortNameMark) {
		return false
	}
	long, err := longPath(path)
	return err == nil && !strings.EqualFold(filepath.Base(long), base)
}

func longPath(path string) (string, error) {
	short, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return "", err
	}
	long := make([]uint16, windows.MAX_LONG_PATH)
	n, err := windows.GetLongPathName(short, &long[0], windows.MAX_LONG_PATH)
	if err != nil {
		return "", err
	}
	return windows.UTF16ToString(long[:n]), nil
}

func expandBelow(root, path string) string {
	below, _ := relUnder(root, path, pathSep)
	if !strings.ContainsRune(below, shortNameMark) {
		return path
	}
	for dir := path; !samePath(dir, root); dir = filepath.Dir(dir) {
		long, err := longPath(dir)
		if err != nil {
			continue
		}
		expanded := root
		names := strings.Split(long, string(pathSep))
		known, _ := relUnder(root, dir, pathSep)
		depth := strings.Count(known, string(pathSep)) + 1
		for _, name := range names[len(names)-depth:] {
			expanded = joinPath(expanded, name)
		}
		return expanded + path[len(dir):]
	}
	return path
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
