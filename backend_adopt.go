//go:build !fsd_poll && (windows || darwin)

package fsd

import (
	"errors"
	"fmt"
	"io"
	"os"
)

const (
	adoptReadDirChunk = 256
	errAdoptWalk      = "scan %q: %w"
)

func adoptTree(root string, prune pruneFunc, found func(path string, isDir bool), bt *batch, stack []string) []string {
	if prune(root) {
		return stack
	}
	stack = append(stack[:0], root)
	for len(stack) > 0 {
		dir := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		var err error
		stack, err = adoptDir(dir, prune, found, stack)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			bt.fail(fmt.Errorf(errAdoptWalk, dir, err))
		}
	}
	return stack[:0]
}

func adoptDir(dir string, prune pruneFunc, found func(path string, isDir bool), stack []string) ([]string, error) {
	f, err := openDir(dir)
	if err != nil {
		return stack, err
	}
	defer f.Close()
	for {
		entries, err := f.ReadDir(adoptReadDirChunk)
		for _, entry := range entries {
			path := joinPath(dir, entry.Name())
			isDir := entry.IsDir()
			found(path, isDir)
			if isDir && !prune(path) {
				stack = append(stack, path)
			}
		}
		if err == io.EOF {
			return stack, nil
		}
		if err != nil {
			return stack, err
		}
	}
}
