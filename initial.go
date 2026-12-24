package fsd

import "slices"

type initialScan struct {
	found    map[string]bool
	reported map[string]struct{}
	left     map[string]struct{}
}

func newInitialScan() *initialScan {
	return &initialScan{
		found:    make(map[string]bool),
		reported: make(map[string]struct{}),
		left:     make(map[string]struct{}),
	}
}

func (s *initialScan) note(raw rawEvent) {
	if !(entryKinds | renameKinds).has(raw.kind) {
		return
	}
	key := foldKey(raw.path)
	s.reported[key] = struct{}{}
	if raw.kind == Delete || raw.kind == MoveOut {
		s.left[key] = struct{}{}
	}
}

func (s *initialScan) unreported() []string {
	paths := sortedKeys(s.found)
	return slices.DeleteFunc(paths, func(path string) bool {
		key := foldKey(path)
		if _, ok := s.reported[key]; ok {
			return true
		}
		return len(s.left) > 0 && anyAncestor(key, func(dir string) bool {
			_, left := s.left[dir]
			return left
		})
	})
}
