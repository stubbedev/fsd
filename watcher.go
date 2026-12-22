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
	errRecoverRootMsg = "recover watch %q: %w"
	errFlushMsg       = "flush pending changes: %w"
	eventChanSize     = 64
	recoverAttempts   = 8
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
	onFlush   bool
	limit     int

	be      backend
	out     chan Event
	errs    chan error
	inject  chan rawEvent
	done    chan struct{}
	index   *specIndex
	pruneFn pruneFunc

	opMu        sync.Mutex
	closed      bool
	groups      []*specGroup
	registered  map[string]struct{}
	plan        *rootPlan
	droppedErrs atomic.Uint64
	wg          sync.WaitGroup

	recoverMu  sync.Mutex
	lostMu     sync.Mutex
	lost       []string
	recovering atomic.Int64

	flushMu   sync.Mutex
	flushReq  chan []Event
	flushResp chan []Event
	flushBuf  []Event
}

func New(opts ...Option) (*Watcher, error) {
	return newWatcher(newBackend, opts...)
}

func newWatcher(openBackend func(kernelHints) (backend, error), opts ...Option) (*Watcher, error) {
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
	kinds := cfg.kinds
	if kinds == 0 {
		kinds = allKinds
	}
	w := &Watcher{
		baseSlash:  baseSlash,
		include:    include,
		exclude:    exclude,
		kinds:      kinds,
		filter:     cfg.filter,
		debounce:   cfg.debounce,
		initial:    cfg.initial,
		onFlush:    cfg.onFlush,
		limit:      cfg.buffer,
		out:        make(chan Event, min(cfg.buffer, eventChanSize)),
		errs:       make(chan error, defaultErrorBuffer),
		inject:     make(chan rawEvent, eventChanSize),
		done:       make(chan struct{}),
		index:      newSpecIndex(),
		registered: make(map[string]struct{}),
		plan:       newRootPlan(nestRoots),
		flushReq:   make(chan []Event),
		flushResp:  make(chan []Event),
	}
	w.pruneFn = w.prune
	if w.be, err = openBackend(w); err != nil {
		return nil, err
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
	var added []*specGroup
	for _, raw := range patterns {
		if _, ok := w.registered[raw]; ok || slices.ContainsFunc(added, func(g *specGroup) bool { return g.raw == raw }) {
			continue
		}
		specs, err := compileWatchPattern(raw, w.baseSlash)
		if err != nil {
			return fmt.Errorf(errAddPatternMsg, raw, err)
		}
		added = append(added, &specGroup{raw: raw, specs: specs})
	}
	if len(added) == 0 {
		return nil
	}
	specs := locateSpecs(added)
	w.index.add(specs)
	change := w.plan.add(specs)
	if err := w.applyChange(change); err != nil {
		w.index.remove(specs)
		w.plan.revert(change)
		w.restoreChange(change)
		return err
	}
	w.groups = append(w.groups, added...)
	for _, g := range added {
		w.registered[g.raw] = struct{}{}
	}
	if w.initial {
		w.wg.Go(func() {
			w.emitInitial(flattenSpecs(added))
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
	var kept, removed []*specGroup
	for _, g := range w.groups {
		if slices.Contains(patterns, g.raw) {
			removed = append(removed, g)
		} else {
			kept = append(kept, g)
		}
	}
	if len(removed) == 0 {
		return nil
	}
	removedSpecs := flattenSpecs(removed)
	w.index.remove(removedSpecs)
	next := newRootPlan(nestRoots)
	next.add(locateSpecs(kept))
	if touched, err := w.switchPlan(next, removedSpecs); err != nil {
		w.index.add(removedSpecs)
		for _, key := range touched {
			if prev, ok := w.plan.roots[key]; ok {
				w.rewatch(*prev)
			} else {
				w.be.unwatch(next.roots[key].path)
			}
		}
		return err
	}
	w.groups = kept
	for _, g := range removed {
		delete(w.registered, g.raw)
	}
	return nil
}

func (w *Watcher) Flush(handle func(Event)) error {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()
	if err := w.be.flush(); err != nil {
		return fmt.Errorf(errFlushMsg, err)
	}
	pending, err := w.collect(w.flushBuf[:0])
	if err != nil {
		return err
	}
	if w.recovering.Load() > 0 {
		w.recoverRoots()
		if pending, err = w.collect(pending); err != nil {
			return err
		}
	}
	for _, ev := range pending {
		handle(ev)
	}
	clear(pending)
	w.flushBuf = pending[:0]
	return nil
}

func (w *Watcher) collect(pending []Event) ([]Event, error) {
	select {
	case w.flushReq <- pending:
	case <-w.done:
		return nil, fmt.Errorf(errFlushMsg, ErrClosed)
	}
	select {
	case pending = <-w.flushResp:
		return pending, nil
	case <-w.done:
		return nil, fmt.Errorf(errFlushMsg, ErrClosed)
	}
}

func (w *Watcher) rootLost(root string) {
	w.recovering.Add(1)
	w.lostMu.Lock()
	w.lost = append(w.lost, root)
	w.lostMu.Unlock()
	if !w.onFlush {
		w.wg.Go(w.recoverRoots)
	}
}

func (w *Watcher) recoverRoots() {
	w.recoverMu.Lock()
	defer w.recoverMu.Unlock()
	w.lostMu.Lock()
	lost := w.lost
	w.lost = nil
	w.lostMu.Unlock()
	for _, root := range lost {
		specs, err := w.relocate(root)
		if err != nil {
			w.reportError(fmt.Errorf(errRecoverRootMsg, root, err))
		}
		w.emitInitial(specs)
		w.recovering.Add(-1)
	}
}

func (w *Watcher) relocate(root string) ([]*watchSpec, error) {
	w.opMu.Lock()
	defer w.opMu.Unlock()
	if w.closed {
		return nil, nil
	}
	specs := w.plan.drop(root, flattenSpecs(w.groups))
	if len(specs) == 0 {
		return nil, nil
	}
	var err error
	for range recoverAttempts {
		locate(specs)
		change := w.plan.add(specs)
		if err = w.applyChange(change); err == nil {
			return specs, nil
		}
		w.plan.revert(change)
		w.restoreChange(change)
		if !errors.Is(err, fs.ErrNotExist) {
			break
		}
	}
	return nil, err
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

func flattenSpecs(groups []*specGroup) []*watchSpec {
	var specs []*watchSpec
	for _, g := range groups {
		specs = append(specs, g.specs...)
	}
	return specs
}

func locateSpecs(groups []*specGroup) []*watchSpec {
	specs := flattenSpecs(groups)
	locate(specs)
	return specs
}

func locate(specs []*watchSpec) {
	found := make(map[string]string)
	for _, spec := range specs {
		existing, ok := found[spec.root]
		if !ok {
			existing = existingDirRoot(spec.root)
			found[spec.root] = existing
		}
		spec.existing = existing
	}
}

func (w *Watcher) prune(dir string) bool {
	dirSlash := filepath.ToSlash(dir)
	for _, m := range w.exclude {
		if m.allDescendantsMatched(dirSlash) {
			return true
		}
	}
	if len(w.include) > 0 && !slices.ContainsFunc(w.include, func(m *pathMatcher) bool {
		return m.canMatchDescendant(dirSlash)
	}) {
		return true
	}
	return !w.index.needsDir(dirSlash)
}

func (w *Watcher) modifiesChildren(dir string) bool {
	return w.kinds.has(Modify) && w.index.modifiesChildren(filepath.ToSlash(dir))
}

func (w *Watcher) eachLiteralFile(dir string, fn func(name string)) {
	if w.kinds.has(Modify) {
		w.index.eachLiteralFile(filepath.ToSlash(dir), fn)
	}
}

func (w *Watcher) watchesFile(path string) bool {
	return w.kinds.has(Modify) && w.index.literalFileAt(filepath.ToSlash(path))
}

func (w *Watcher) reportsModify() bool { return w.kinds.has(Modify) }

func (w *Watcher) flushOnly() bool { return w.onFlush }

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func (w *Watcher) applyChange(change *planChange) error {
	for _, key := range sortedKeys(change.watch) {
		root := *change.watch[key]
		if err := w.be.watch(root, w.pruneFn); err != nil {
			return fmt.Errorf(errWatchRootMsg, root.path, err)
		}
	}
	for _, key := range sortedKeys(change.extend) {
		root := *w.plan.roots[key]
		if err := w.be.extend(root, w.pruneFn, change.extend[key]); err != nil {
			return fmt.Errorf(errWatchRootMsg, root.path, err)
		}
	}
	for _, key := range sortedKeys(change.dropped) {
		w.be.unwatch(change.dropped[key].path)
	}
	return nil
}

func (w *Watcher) restoreChange(change *planChange) {
	for _, key := range sortedKeys(change.watch) {
		if _, existed := change.before[key]; !existed {
			w.be.unwatch(change.watch[key].path)
		}
	}
	for _, key := range sortedKeys(change.before) {
		w.rewatch(change.before[key])
	}
	for _, key := range sortedKeys(change.extend) {
		if r, ok := w.plan.roots[key]; ok {
			w.rewatch(*r)
		}
	}
}

func (w *Watcher) rewatch(root watchRoot) {
	if err := w.be.watch(root, w.pruneFn); err != nil {
		w.reportError(fmt.Errorf(errRestoreRootMsg, root.path, err))
	}
}

func (w *Watcher) switchPlan(next *rootPlan, removed []*watchSpec) ([]string, error) {
	current := w.plan.roots
	var touched []string
	for _, key := range sortedKeys(next.roots) {
		root := *next.roots[key]
		prev, existed := current[key]
		if existed && prev.subtree == root.subtree && !slices.ContainsFunc(removed, func(s *watchSpec) bool {
			return isPathUnder(root.path, s.existing)
		}) {
			continue
		}
		touched = append(touched, key)
		if err := w.be.watch(root, w.pruneFn); err != nil {
			return touched, fmt.Errorf(errWatchRootMsg, root.path, err)
		}
	}
	for _, key := range sortedKeys(current) {
		if _, ok := next.roots[key]; !ok {
			w.be.unwatch(current[key].path)
		}
	}
	w.plan = next
	return nil, nil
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
	if !w.index.match(slash) {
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

func pendingKeyOf(ev Event) pendingKey { return pendingKey{path: ev.Path, kind: ev.Kind} }

type coalescer struct {
	quiet   time.Duration
	limit   int
	latest  map[pendingKey]int
	entries []Event
	head    int
	timer   *time.Timer
	timerC  <-chan time.Time
}

func (c *coalescer) add(ev Event) bool {
	key := pendingKeyOf(ev)
	if _, repeated := c.latest[key]; !repeated && len(c.latest) >= c.limit {
		return false
	}
	if len(c.entries) == cap(c.entries) && len(c.latest) <= len(c.entries)/2 {
		c.compact()
	}
	c.latest[key] = len(c.entries)
	c.entries = append(c.entries, ev)
	if c.timerC == nil {
		c.arm(c.quiet)
	}
	return true
}

func (c *coalescer) superseded(i int) bool { return c.latest[pendingKeyOf(c.entries[i])] != i }

func (c *coalescer) compact() {
	kept := 0
	for i := c.head; i < len(c.entries); i++ {
		if c.superseded(i) {
			continue
		}
		c.entries[kept] = c.entries[i]
		c.latest[pendingKeyOf(c.entries[kept])] = kept
		kept++
	}
	clear(c.entries[kept:])
	c.entries = c.entries[:kept]
	c.head = 0
}

func (c *coalescer) arm(d time.Duration) {
	if c.timer == nil {
		c.timer = time.NewTimer(d)
	} else {
		c.timer.Reset(d)
	}
	c.timerC = c.timer.C
}

func (c *coalescer) release(now time.Time, emit func(Event)) {
	c.timerC = nil
	for ; c.head < len(c.entries); c.head++ {
		ev := c.entries[c.head]
		if !c.superseded(c.head) {
			if wait := c.quiet - now.Sub(ev.Time); wait > 0 {
				c.arm(wait)
				return
			}
			delete(c.latest, pendingKeyOf(ev))
			emit(ev)
		}
		c.entries[c.head] = Event{}
	}
	c.entries = c.entries[:0]
	c.head = 0
}

func (c *coalescer) releaseAll(emit func(Event)) {
	for i := c.head; i < len(c.entries); i++ {
		if !c.superseded(i) {
			emit(c.entries[i])
		}
	}
	clear(c.latest)
	clear(c.entries)
	c.entries = c.entries[:0]
	c.head = 0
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
	c := &coalescer{quiet: w.debounce, limit: w.limit, latest: make(map[pendingKey]int)}
	deliver, held := w.out, w.limit-cap(w.out)
	if w.onFlush {
		deliver, held = nil, w.limit
	}
	q := &eventQueue{limit: held}
	overflowed := false
	var dropErr *DroppedErrorsError
	enqueue := func(ev Event) {
		if q.len() == 0 {
			select {
			case deliver <- ev:
				return
			default:
			}
		}
		if !q.push(ev) {
			overflowed = true
		}
	}
	backendError := func(err error) {
		if errors.Is(err, ErrOverflow) {
			overflowed = true
			return
		}
		if lost, ok := errors.AsType[*rootLostError](err); ok {
			w.rootLost(lost.root)
			return
		}
		w.reportError(err)
	}
	handle := func(raw rawEvent) {
		ev, ok := w.translate(raw)
		switch {
		case !ok:
		case w.debounce > 0:
			if !c.add(ev) {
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
			out = deliver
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
			backendError(err)
		case overflowCh <- ErrOverflow:
			overflowed = false
		case dropCh <- dropErr:
			w.droppedErrs.Add(-dropErr.Count)
			dropErr = nil
		case raw := <-w.inject:
			handle(raw)
		case <-c.timerC:
			c.release(time.Now(), enqueue)
		case pending := <-w.flushReq:
			for drained := false; !drained; {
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
					backendError(err)
				case raw := <-w.inject:
					handle(raw)
				default:
					drained = true
				}
			}
			c.releaseAll(enqueue)
			for collected := false; !collected; {
				select {
				case ev := <-w.out:
					pending = append(pending, ev)
				default:
					collected = true
				}
			}
			for ; q.len() > 0; q.pop() {
				pending = append(pending, q.items[q.head])
			}
			if overflowed {
				select {
				case w.errs <- ErrOverflow:
					overflowed = false
				default:
				}
			}
			select {
			case w.flushResp <- pending:
			case <-w.done:
				return
			}
		case <-w.done:
			return
		}
	}
}

func (w *Watcher) emitInitial(specs []*watchSpec) {
	prune := w.pruneFn
	found := make(map[string]bool)
	for _, spec := range specs {
		w.scanInitial(spec, prune, found)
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
