package fsd

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	errClosedAddMsg   = "add %d pattern(s): %w"
	errClosedDelMsg   = "remove %d pattern(s): %w"
	errStatBaseMsg    = "stat base directory %q: %w"
	errNotDirBase     = "base directory %q is not a directory"
	errGetwdMsg       = "get working directory: %w"
	errAddPatternMsg  = "add watch pattern %q: %w"
	errWatchRootMsg   = "watch %q: %w"
	errRestoreRootMsg = "restore watch %q: %w"
	errScanInitialMsg = "scan initial path %q: %w"
)

type specGroup struct {
	raw   string
	specs []*watchSpec
}

type specSet struct {
	groups []*specGroup
}

type Watcher struct {
	baseSlash string
	include   []*pathMatcher
	exclude   []*pathMatcher
	kinds     kindSet
	filter    func(Event) bool
	debounce  time.Duration
	initial   bool

	be     backend
	out    chan Event
	errs   chan error
	inject chan rawEvent
	done   chan struct{}

	opMu        sync.Mutex
	closed      bool
	specs       atomic.Pointer[specSet]
	droppedErrs atomic.Uint64
	wg          sync.WaitGroup
}

func New(opts ...Option) (*Watcher, error) {
	return newWatcher(newBackend, opts...)
}

func newWatcher(openBackend func() (backend, error), opts ...Option) (*Watcher, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf(errGetwdMsg, err)
	}
	cfg := config{base: cwd, buffer: defaultBufferSize}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	info, err := os.Stat(cfg.base)
	if err != nil {
		return nil, fmt.Errorf(errStatBaseMsg, cfg.base, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf(errNotDirBase, cfg.base)
	}
	baseSlash := filepath.ToSlash(cfg.base)
	include, err := compileFilterPatterns(cfg.include, baseSlash)
	if err != nil {
		return nil, err
	}
	exclude, err := compileFilterPatterns(cfg.exclude, baseSlash)
	if err != nil {
		return nil, err
	}
	be, err := openBackend()
	if err != nil {
		return nil, err
	}
	kinds := cfg.kinds
	if kinds == 0 {
		kinds = allKinds
	}
	w := &Watcher{
		baseSlash: baseSlash,
		include:   include,
		exclude:   exclude,
		kinds:     kinds,
		filter:    cfg.filter,
		debounce:  cfg.debounce,
		initial:   cfg.initial,
		be:        be,
		out:       make(chan Event, cfg.buffer),
		errs:      make(chan error, defaultErrorBuffer),
		inject:    make(chan rawEvent, backendEventBuffer),
		done:      make(chan struct{}),
	}
	w.wg.Go(w.pump)
	if err := w.Add(cfg.paths...); err != nil {
		_ = w.Close()
		return nil, err
	}
	return w, nil
}

func (w *Watcher) Events() <-chan Event { return w.out }

func (w *Watcher) Errors() <-chan error { return w.errs }

func (w *Watcher) Add(patterns ...string) error {
	w.opMu.Lock()
	defer w.opMu.Unlock()
	if len(patterns) == 0 {
		return nil
	}
	if w.closed {
		return fmt.Errorf(errClosedAddMsg, len(patterns), ErrClosed)
	}
	oldGroups := w.snapshotGroups()
	seen := make(map[string]bool, len(oldGroups)+len(patterns))
	for _, g := range oldGroups {
		seen[g.raw] = true
	}
	var added []*specGroup
	for _, raw := range patterns {
		if seen[raw] {
			continue
		}
		specs, err := compileWatchPattern(raw, w.baseSlash)
		if err != nil {
			return fmt.Errorf(errAddPatternMsg, raw, err)
		}
		seen[raw] = true
		added = append(added, &specGroup{raw: raw, specs: specs})
	}
	if len(added) == 0 {
		return nil
	}
	if err := w.updatePatterns(oldGroups, slices.Concat(oldGroups, added)); err != nil {
		return err
	}
	if w.initial {
		w.wg.Go(func() {
			w.emitInitial(added)
		})
	}
	return nil
}

func (w *Watcher) Remove(patterns ...string) error {
	w.opMu.Lock()
	defer w.opMu.Unlock()
	if len(patterns) == 0 {
		return nil
	}
	if w.closed {
		return fmt.Errorf(errClosedDelMsg, len(patterns), ErrClosed)
	}
	oldGroups := w.snapshotGroups()
	newGroups := slices.DeleteFunc(slices.Clone(oldGroups), func(g *specGroup) bool {
		return slices.Contains(patterns, g.raw)
	})
	if len(newGroups) == len(oldGroups) {
		return nil
	}
	return w.updatePatterns(oldGroups, newGroups)
}

func (w *Watcher) Close() error {
	w.opMu.Lock()
	if w.closed {
		w.opMu.Unlock()
		return nil
	}
	w.closed = true
	close(w.done)
	err := w.be.close()
	w.opMu.Unlock()
	w.wg.Wait()
	close(w.out)
	close(w.errs)
	return err
}

func (w *Watcher) buildPrune(groups []*specGroup) pruneFunc {
	var specs []*watchSpec
	for _, g := range groups {
		specs = append(specs, g.specs...)
	}
	include := w.include
	exclude := w.exclude
	return func(dir string) bool {
		dirSlash := filepath.ToSlash(dir)
		for _, m := range exclude {
			if m.allDescendantsMatched(dirSlash) {
				return true
			}
		}
		if len(include) > 0 && !slices.ContainsFunc(include, func(m *pathMatcher) bool {
			return m.canMatchDescendant(dirSlash)
		}) {
			return true
		}
		for _, spec := range specs {
			if rel, ok := relUnder(spec.rootSlash, dirSlash, slashSep[0]); ok {
				if rel == "" || spec.matcher.canMatchDescendant(rel) {
					return false
				}
				continue
			}
			if _, ok := relUnder(dirSlash, spec.rootSlash, slashSep[0]); ok {
				return false
			}
		}
		return true
	}
}

type addedWatcher interface {
	watchAdded(root string, prune pruneFunc, additions []string) error
}

func addedSpecRoots(oldGroups, newGroups []*specGroup) ([]string, bool) {
	for _, g := range oldGroups {
		if !slices.ContainsFunc(newGroups, func(n *specGroup) bool { return n.raw == g.raw }) {
			return nil, false
		}
	}
	old := make(map[string]bool, len(oldGroups))
	for _, g := range oldGroups {
		old[g.raw] = true
	}
	var roots []string
	for _, g := range newGroups {
		if old[g.raw] {
			continue
		}
		for _, spec := range g.specs {
			roots = append(roots, existingDirRoot(spec.root))
		}
	}
	return roots, true
}

func relUnderPrefix(root, path string) bool {
	if samePath(root, path) {
		return true
	}
	_, ok := relUnder(root, path, pathSep)
	return ok
}

func (w *Watcher) updatePatterns(oldGroups, newGroups []*specGroup) error {
	oldRoots := backendRoots(oldGroups)
	newRoots := backendRoots(newGroups)
	pruneNew := w.buildPrune(newGroups)
	addedRoots, addedOnly := addedSpecRoots(oldGroups, newGroups)
	aw, hasAddedWatcher := w.be.(addedWatcher)
	for i, root := range newRoots {
		if addedOnly && hasAddedWatcher {
			if err := aw.watchAdded(root, pruneNew, addedRoots); err != nil {
				w.restoreRoots(oldRoots, newRoots[:i], w.buildPrune(oldGroups))
				return fmt.Errorf(errWatchRootMsg, root, err)
			}
			continue
		}
		if err := w.be.watch(root, pruneNew); err != nil {
			w.restoreRoots(oldRoots, newRoots[:i], w.buildPrune(oldGroups))
			return fmt.Errorf(errWatchRootMsg, root, err)
		}
	}
	for _, root := range oldRoots {
		if slices.Contains(newRoots, root) {
			continue
		}
		if slices.ContainsFunc(newRoots, func(n string) bool { return relUnderPrefix(n, root) }) {
			continue
		}
		w.be.unwatch(root)
	}
	w.specs.Store(&specSet{groups: newGroups})
	return nil
}

func (w *Watcher) restoreRoots(oldRoots, touched []string, pruneOld pruneFunc) {
	for _, root := range touched {
		if !slices.Contains(oldRoots, root) {
			w.be.unwatch(root)
			continue
		}
		if err := w.be.watch(root, pruneOld); err != nil {
			w.reportError(fmt.Errorf(errRestoreRootMsg, root, err))
		}
	}
}

func backendRoots(groups []*specGroup) []string {
	var candidates []string
	for _, g := range groups {
		for _, spec := range g.specs {
			candidates = append(candidates, existingDirRoot(spec.root))
		}
	}
	slices.Sort(candidates)
	candidates = slices.Compact(candidates)
	roots := candidates[:0:0]
	for _, root := range candidates {
		if !coveredByAny(root, candidates) {
			roots = append(roots, root)
		}
	}
	return roots
}

func coveredByAny(root string, roots []string) bool {
	for _, other := range roots {
		if rel, ok := relUnder(other, root, pathSep); ok && rel != "" {
			return true
		}
	}
	return false
}

func existingDirRoot(path string) string {
	cur := filepath.Clean(path)
	for {
		info, err := os.Stat(cur)
		if err == nil && info.IsDir() {
			return cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur
		}
		cur = parent
	}
}

func (w *Watcher) matchSpecs(slashPath string) bool {
	for _, group := range w.snapshotGroups() {
		for _, spec := range group.specs {
			if spec.match(slashPath) {
				return true
			}
		}
	}
	return false
}

func (w *Watcher) translate(raw rawEvent) (Event, bool) {
	if !w.accept(raw) {
		return Event{}, false
	}
	ev := Event{
		Kind:  raw.kind,
		Path:  raw.path,
		IsDir: raw.isDir,
		Time:  time.Now().UTC(),
	}
	if w.filter != nil && !w.filter(ev) {
		return Event{}, false
	}
	return ev, true
}

func (w *Watcher) accept(raw rawEvent) bool {
	if !w.kinds.has(raw.kind) {
		return false
	}
	slash := filepath.ToSlash(raw.path)
	if !w.matchSpecs(slash) {
		return false
	}
	if len(w.include) > 0 && !slices.ContainsFunc(w.include, func(m *pathMatcher) bool { return m.match(slash) }) {
		return false
	}
	return !slices.ContainsFunc(w.exclude, func(m *pathMatcher) bool { return m.match(slash) })
}

type pendingKey struct {
	path string
	kind EventKind
}

type coalescer struct {
	debounce time.Duration
	index    map[pendingKey]int
	entries  []Event
	timer    *time.Timer
	timerC   <-chan time.Time
}

func (c *coalescer) add(ev Event) {
	key := pendingKey{path: ev.Path, kind: ev.Kind}
	if idx, ok := c.index[key]; ok {
		c.entries[idx] = ev
	} else {
		c.index[key] = len(c.entries)
		c.entries = append(c.entries, ev)
	}
	if c.timer == nil {
		c.timer = time.NewTimer(c.debounce)
	} else {
		c.timer.Reset(c.debounce)
	}
	c.timerC = c.timer.C
}

func (c *coalescer) reset() {
	clear(c.index)
	clear(c.entries)
	c.entries = c.entries[:0]
	c.timerC = nil
}

func (w *Watcher) pump() {
	eventsCh := w.be.events()
	errorsCh := w.be.errors()
	c := &coalescer{debounce: w.debounce, index: make(map[pendingKey]int)}
	var dropCh chan<- error
	var dropErr *DroppedErrorsError
	send := func(ev Event) {
		select {
		case w.out <- ev:
		case <-w.done:
		}
	}
	handle := func(raw rawEvent) {
		ev, ok := w.translate(raw)
		switch {
		case !ok:
		case w.debounce > 0:
			c.add(ev)
		default:
			send(ev)
		}
	}
	for {
		if dropCh == nil {
			if n := w.droppedErrs.Load(); n > 0 {
				dropErr = &DroppedErrorsError{Count: n}
				dropCh = w.errs
			}
		}
		select {
		case raw, ok := <-eventsCh:
			if !ok {
				eventsCh = nil
				continue
			}
			handle(raw)
		case err, ok := <-errorsCh:
			if !ok {
				errorsCh = nil
				continue
			}
			w.reportError(err)
		case dropCh <- dropErr:
			w.droppedErrs.Add(-dropErr.Count)
			dropCh = nil
		case raw := <-w.inject:
			handle(raw)
		case <-c.timerC:
			for _, ev := range c.entries {
				send(ev)
			}
			c.reset()
		case <-w.done:
			for _, ev := range c.entries {
				select {
				case w.out <- ev:
				default:
				}
			}
			return
		}
	}
}

func (w *Watcher) emitInitial(groups []*specGroup) {
	prune := w.buildPrune(w.snapshotGroups())
	found := make(map[string]bool)
	for _, group := range groups {
		for _, spec := range group.specs {
			w.scanInitial(spec, prune, found)
		}
	}
	paths := make([]string, 0, len(found))
	for path := range found {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	for _, path := range paths {
		select {
		case w.inject <- rawEvent{path: path, kind: Create, isDir: found[path]}:
		case <-w.done:
			return
		}
	}
}

func (w *Watcher) scanInitial(spec *watchSpec, prune pruneFunc, found map[string]bool) {
	root := spec.root
	info, err := os.Stat(root)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			w.reportError(fmt.Errorf(errScanInitialMsg, root, err))
		}
		return
	}
	if !info.IsDir() {
		if spec.match(filepath.ToSlash(root)) {
			found[filepath.Clean(root)] = false
		}
		return
	}
	walkErr := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		select {
		case <-w.done:
			return filepath.SkipAll
		default:
		}
		if err != nil {
			if path == root {
				return err
			}
			w.reportError(fmt.Errorf(errScanInitialMsg, path, err))
			if d != nil && d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if path == root {
			return nil
		}
		if d.IsDir() && prune(path) {
			return filepath.SkipDir
		}
		if spec.match(filepath.ToSlash(path)) {
			found[filepath.Clean(path)] = d.IsDir()
		}
		return nil
	})
	if walkErr != nil {
		w.reportError(fmt.Errorf(errScanInitialMsg, root, walkErr))
	}
}

func (w *Watcher) snapshotGroups() []*specGroup {
	snap := w.specs.Load()
	if snap == nil {
		return nil
	}
	return snap.groups
}

func (w *Watcher) reportError(err error) {
	select {
	case w.errs <- err:
	default:
		w.droppedErrs.Add(1)
	}
}
