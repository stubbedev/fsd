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
	eventChanSize     = 64
)

type specGroup struct {
	raw   string
	specs []*watchSpec
}

type Watcher struct {
	baseSlash string
	include   []*pathMatcher
	exclude   []*pathMatcher
	kinds     kindSet
	filter    func(Event) bool
	debounce  time.Duration
	initial   bool
	limit     int

	be     backend
	out    chan Event
	errs   chan error
	inject chan rawEvent
	done   chan struct{}

	opMu        sync.Mutex
	closed      bool
	roots       []watchRoot
	specs       atomic.Pointer[specIndex]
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
		limit:     cfg.buffer,
		be:        be,
		out:       make(chan Event, min(cfg.buffer, eventChanSize)),
		errs:      make(chan error, defaultErrorBuffer),
		inject:    make(chan rawEvent, eventChanSize),
		done:      make(chan struct{}),
	}
	w.specs.Store(newSpecIndex(nil))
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
	old := w.specs.Load()
	seen := make(map[string]bool, len(old.groups)+len(patterns))
	for _, g := range old.groups {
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
	if err := w.apply(old, newSpecIndex(slices.Concat(old.groups, added)), added); err != nil {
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
	old := w.specs.Load()
	kept := slices.DeleteFunc(slices.Clone(old.groups), func(g *specGroup) bool {
		return slices.Contains(patterns, g.raw)
	})
	if len(kept) == len(old.groups) {
		return nil
	}
	return w.apply(old, newSpecIndex(kept), nil)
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

func (w *Watcher) buildPrune(idx *specIndex) pruneFunc {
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
		return !idx.needsDir(dirSlash)
	}
}

func (w *Watcher) apply(old, next *specIndex, added []*specGroup) error {
	roots := next.plan(nestRoots)
	prune := w.buildPrune(next)
	previous := make(map[string]watchRoot, len(w.roots))
	for _, r := range w.roots {
		previous[string(appendFold(nil, r.path))] = r
	}
	w.specs.Store(next)
	for i, root := range roots {
		prev, existed := previous[string(appendFold(nil, root.path))]
		var err error
		if existed && added != nil && prev.subtree == root.subtree {
			err = w.be.extend(root, prune, addedRegions(root.path, added))
		} else {
			err = w.be.watch(root, prune)
		}
		if err != nil {
			w.specs.Store(old)
			w.restore(previous, roots[:i+1], w.buildPrune(old))
			return fmt.Errorf(errWatchRootMsg, root.path, err)
		}
	}
	current := make(map[string]struct{}, len(roots))
	for _, r := range roots {
		current[string(appendFold(nil, r.path))] = struct{}{}
	}
	for key, r := range previous {
		if _, ok := current[key]; !ok {
			w.be.unwatch(r.path)
		}
	}
	w.roots = roots
	return nil
}

func addedRegions(root string, added []*specGroup) []string {
	var regions []string
	for _, g := range added {
		for _, spec := range g.specs {
			region := existingDirRoot(spec.root)
			if samePath(region, root) || isPathUnder(root, region) {
				regions = append(regions, region)
			}
		}
	}
	return regions
}

func (w *Watcher) restore(previous map[string]watchRoot, touched []watchRoot, prune pruneFunc) {
	for _, root := range touched {
		prev, existed := previous[string(appendFold(nil, root.path))]
		if !existed {
			w.be.unwatch(root.path)
			continue
		}
		if err := w.be.watch(prev, prune); err != nil {
			w.reportError(fmt.Errorf(errRestoreRootMsg, prev.path, err))
		}
	}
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
	if !w.specs.Load().match(slash) {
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

func (c *coalescer) add(ev Event, limit int) bool {
	key := pendingKey{path: ev.Path, kind: ev.Kind}
	if idx, ok := c.index[key]; ok {
		c.entries[idx] = ev
	} else {
		if len(c.entries) >= limit {
			return false
		}
		c.index[key] = len(c.entries)
		c.entries = append(c.entries, ev)
	}
	if c.timer == nil {
		c.timer = time.NewTimer(c.debounce)
	} else {
		c.timer.Reset(c.debounce)
	}
	c.timerC = c.timer.C
	return true
}

func (c *coalescer) reset() {
	clear(c.index)
	clear(c.entries)
	c.entries = c.entries[:0]
	c.timerC = nil
}

type eventQueue struct {
	items []Event
	head  int
	limit int
}

func (q *eventQueue) len() int { return len(q.items) - q.head }

func (q *eventQueue) push(ev Event) bool {
	if q.len() >= q.limit {
		return false
	}
	if q.head > 0 && len(q.items) == cap(q.items) {
		n := copy(q.items, q.items[q.head:])
		clear(q.items[n:])
		q.items = q.items[:n]
		q.head = 0
	}
	q.items = append(q.items, ev)
	return true
}

func (q *eventQueue) pop() {
	q.items[q.head] = Event{}
	q.head++
	if q.head == len(q.items) {
		q.items = q.items[:0]
		q.head = 0
	}
}

func (w *Watcher) pump() {
	eventsCh := w.be.events()
	errorsCh := w.be.errors()
	c := &coalescer{debounce: w.debounce, index: make(map[pendingKey]int)}
	q := &eventQueue{limit: w.limit - cap(w.out)}
	overflowed := false
	var dropErr *DroppedErrorsError
	enqueue := func(ev Event) {
		if q.len() == 0 {
			select {
			case w.out <- ev:
				return
			default:
			}
		}
		if !q.push(ev) {
			overflowed = true
		}
	}
	handle := func(raw rawEvent) {
		ev, ok := w.translate(raw)
		switch {
		case !ok:
		case w.debounce > 0:
			if !c.add(ev, w.limit) {
				overflowed = true
			}
		default:
			enqueue(ev)
		}
	}
	for {
		var out chan<- Event
		var next Event
		if q.len() > 0 {
			out = w.out
			next = q.items[q.head]
		}
		var overflowCh chan<- error
		if overflowed {
			overflowCh = w.errs
		}
		var dropCh chan<- error
		if dropErr == nil {
			if n := w.droppedErrs.Load(); n > 0 {
				dropErr = &DroppedErrorsError{Count: n}
			}
		}
		if dropErr != nil {
			dropCh = w.errs
		}
		select {
		case out <- next:
			q.pop()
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
			if errors.Is(err, ErrOverflow) {
				overflowed = true
				continue
			}
			w.reportError(err)
		case overflowCh <- ErrOverflow:
			overflowed = false
		case dropCh <- dropErr:
			w.droppedErrs.Add(-dropErr.Count)
			dropErr = nil
		case raw := <-w.inject:
			handle(raw)
		case <-c.timerC:
			for _, ev := range c.entries {
				enqueue(ev)
			}
			c.reset()
		case <-w.done:
			return
		}
	}
}

func (w *Watcher) emitInitial(groups []*specGroup) {
	prune := w.buildPrune(w.specs.Load())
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

func (w *Watcher) reportError(err error) {
	select {
	case w.errs <- err:
	default:
		w.droppedErrs.Add(1)
	}
}
