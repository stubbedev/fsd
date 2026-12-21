//go:build !fsd_poll && (windows || (darwin && cgo))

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

func adoptTree(root string, prune pruneFunc, bt *batch, stack []string) []string {
	if prune(root) {
		return stack
	}
	stack = append(stack[:0], root)
	for len(stack) > 0 {
		dir := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		var err error
		stack, err = adoptDir(dir, prune, bt, stack)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			bt.fail(fmt.Errorf(errAdoptWalk, dir, err))
		}
	}
	return stack[:0]
}

func adoptDir(dir string, prune pruneFunc, bt *batch, stack []string) ([]string, error) {
	f, err := os.Open(dir) //nolint:gosec // dir lies under a watched root
	if err != nil {
		return stack, err
	}
	defer f.Close()
	for {
		entries, err := f.ReadDir(adoptReadDirChunk)
		for _, entry := range entries {
			path := dir + string(pathSep) + entry.Name()
			isDir := entry.IsDir()
			bt.add(path, Create, isDir)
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
