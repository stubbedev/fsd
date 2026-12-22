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
	resolveMinDepth = 4
	pathBufSize     = 512
	noAccess        = 0
	finalPathFlags  = 0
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

type resolvedRoot struct {
	final string
}

func (r *resolvedRoot) redirects(root, path string) bool {
	below, _ := relUnder(root, path, pathSep)
	if strings.Count(below, string(pathSep))+1 < resolveMinDepth {
		return redirectedBetween(root, path)
	}
	if r.final == "" {
		final, err := finalPath(root)
		if err != nil {
			return redirectedBetween(root, path)
		}
		r.final = final
	}
	final, err := finalPath(path)
	if err != nil {
		return redirectedBetween(root, path)
	}
	rel, under := relUnder(r.final, final, pathSep)
	return !under || !samePath(rel, below)
}

func finalPath(path string) (string, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return "", err
	}
	handle, err := windows.CreateFile(name, noAccess, winShareAll, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return "", err
	}
	defer func() { _ = windows.CloseHandle(handle) }()
	return readPath(func(buf *uint16, size uint32) (uint32, error) {
		return windows.GetFinalPathNameByHandle(handle, buf, size, finalPathFlags)
	})
}

func readPath(read func(buf *uint16, size uint32) (uint32, error)) (string, error) {
	for size := uint32(pathBufSize); ; {
		buf := make([]uint16, size)
		n, err := read(&buf[0], size)
		if err != nil {
			return "", err
		}
		if n < size {
			return windows.UTF16ToString(buf[:n]), nil
		}
		size = n
	}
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
	return readPath(func(buf *uint16, size uint32) (uint32, error) {
		return windows.GetLongPathName(short, buf, size)
	})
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
