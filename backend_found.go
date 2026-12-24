//go:build !fsd_poll && (linux || windows)

package fsd

import (
	"path/filepath"
	"strings"
)

type foundEntry struct {
	path  string
	isDir bool
	left  bool
	seq   uint64
	until uint64
}

type foundEntries struct {
	queue fifo[foundEntry]
	held  map[string]foundEntry
	left  map[string]uint64
	seq   uint64
}

func newFoundEntries() foundEntries {
	return foundEntries{held: make(map[string]foundEntry), left: make(map[string]uint64)}
}

func (f *foundEntries) pending() bool { return f.queue.len() > 0 }

func (f *foundEntries) push(entry foundEntry) foundEntry {
	f.seq++
	entry.seq = f.seq
	f.queue.push(entry)
	return entry
}

func (f *foundEntries) hold(path string, isDir bool) {
	f.held[foldKey(path)] = f.push(foundEntry{path: path, isDir: isDir})
}

func (f *foundEntries) seal(until uint64) {
	unsealed := f.queue.items[f.queue.head:]
	for i := len(unsealed) - 1; i >= 0 && unsealed[i].until == 0; i-- {
		unsealed[i].until = until
	}
}

func (f *foundEntries) depart(dir string) {
	if f.pending() {
		entry := f.push(foundEntry{path: strings.Clone(dir), left: true})
		f.left[foldKey(entry.path)] = entry.seq
	}
}

func (f *foundEntries) take(path string) (foundEntry, bool) {
	key := foldKey(path)
	entry, held := f.held[key]
	if !held {
		return foundEntry{}, false
	}
	delete(f.held, key)
	stale := len(f.left) > 0 && anyAncestor(key, func(dir string) bool { return f.left[dir] > entry.seq })
	return entry, !stale
}

func (f *foundEntries) reveal(path string, bt *batch) {
	if !f.pending() {
		return
	}
	if entry, held := f.take(path); held {
		f.reveal(filepath.Dir(path), bt)
		bt.add(entry.path, Create, entry.isDir)
	}
}

func (f *foundEntries) claim(path string, bt *batch) bool {
	if !f.pending() {
		return false
	}
	f.reveal(filepath.Dir(path), bt)
	_, held := f.take(path)
	return held
}

func (f *foundEntries) release(reached uint64, bt *batch) {
	for ; f.pending() && f.queue.front().until <= reached; f.queue.pop() {
		entry := f.queue.front()
		key := foldKey(entry.path)
		if entry.left {
			if f.left[key] == entry.seq {
				delete(f.left, key)
			}
			continue
		}
		if f.held[key].seq == entry.seq {
			f.reveal(entry.path, bt)
		}
	}
}
