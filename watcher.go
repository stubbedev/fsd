package fsd

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	errClosedAddMsg = "add %d pattern(s): %w"
	errClosedDelMsg = "remove %d pattern(s): %w"
	errStatBaseMsg  = "stat base directory %q: %w"
	errNotDirBase   = "base directory %q is not a directory"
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
	kinds     map[EventKind]bool
	filter    func(Event) bool
	debounce  time.Duration
	initial   bool

	be     backend
	out    chan Event
	errs   chan error
	inject chan rawEvent
	done   chan struct{}

	opMu   sync.Mutex
	mu     sync.Mutex
	specs  atomic.Pointer[specSet]
	closed bool
	wg     sync.WaitGroup
}

func New(opts ...Option) (*Watcher, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("get working directory: %w", err)
	}
	cfg := config{
		base:   cwd,
		buffer: defaultBufferSize,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	baseAbs, err := filepath.Abs(cfg.base)
	if err != nil {
		return nil, fmt.Errorf("resolve base directory %q: %w", cfg.base, err)
	}
	info, err := os.Stat(baseAbs)
	if err != nil {
		return nil, fmt.Errorf(errStatBaseMsg, baseAbs, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf(errNotDirBase, baseAbs)
	}
	baseSlash := filepath.ToSlash(baseAbs)
	include, err := compileFilterPatterns(cfg.include, baseSlash)
	if err != nil {
		return nil, err
	}
	exclude, err := compileFilterPatterns(cfg.exclude, baseSlash)
	if err != nil {
		return nil, err
	}
	be, err := newBackend()
	if err != nil {
		return nil, err
	}
	w := newWithBackend(&cfg, be, baseSlash, include, exclude)
	if len(cfg.paths) > 0 {
		if err := w.Add(cfg.paths...); err != nil {
			_ = w.Close()
			return nil, err
		}
	}
	return w, nil
}

func newWithBackend(cfg *config, be backend, baseSlash string, include, exclude []*pathMatcher) *Watcher {
	w := &Watcher{
		baseSlash: baseSlash,
		include:   include,
		exclude:   exclude,
		kinds:     cfg.kinds,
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
	return w
}

func (w *Watcher) Events() <-chan Event { return w.out }

func (w *Watcher) Errors() <-chan error { return w.errs }

func (w *Watcher) Add(patterns ...string) error {
	w.opMu.Lock()
	defer w.opMu.Unlock()
	if len(patterns) == 0 {
		return nil
	}
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	if closed {
		return fmt.Errorf(errClosedAddMsg, len(patterns), ErrClosed)
	}
	oldGroups := w.snapshotGroups()
	seen := make(map[string]bool, len(oldGroups))
	for _, g := range oldGroups {
		seen[g.raw] = true
	}
	var added []*specGroup
	compiled := make([]*specGroup, 0, len(patterns))
	for _, raw := range patterns {
		if seen[raw] {
			continue
		}
		specs, err := compileWatchPattern(raw, w.baseSlash)
		if err != nil {
			return fmt.Errorf("add watch pattern %q: %w", raw, err)
		}
		group := &specGroup{raw: raw, specs: specs}
		seen[raw] = true
		added = append(added, group)
		compiled = append(compiled, group)
	}
	if len(compiled) == 0 {
		return nil
	}
	newGroups := make([]*specGroup, 0, len(oldGroups)+len(compiled))
	newGroups = append(newGroups, oldGroups...)
	newGroups = append(newGroups, compiled...)
	if err := w.updatePatterns(oldGroups, newGroups); err != nil {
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
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	if closed {
		return fmt.Errorf(errClosedDelMsg, len(patterns), ErrClosed)
	}
	oldGroups := w.snapshotGroups()
	drop := make(map[string]bool, len(patterns))
	for _, raw := range patterns {
		drop[raw] = true
	}
	newGroups := make([]*specGroup, 0, len(oldGroups))
	removedAny := false
	for _, g := range oldGroups {
		if drop[g.raw] {
			removedAny = true
			continue
		}
		newGroups = append(newGroups, g)
	}
	if !removedAny {
		return nil
	}
	return w.updatePatterns(oldGroups, newGroups)
}

func (w *Watcher) Close() error {
	w.opMu.Lock()
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		w.opMu.Unlock()
		return nil
	}
	w.closed = true
	w.mu.Unlock()
	close(w.done)
	err := w.be.close()
	w.opMu.Unlock()
	w.wg.Wait()
	close(w.out)
	close(w.errs)
	return err
}

func allSpecs(groups []*specGroup) []*watchSpec {
	n := 0
	for _, g := range groups {
		n += len(g.specs)
	}
	specs := make([]*watchSpec, 0, n)
	for _, g := range groups {
		specs = append(specs, g.specs...)
	}
	return specs
}

func (w *Watcher) buildPrune(groups []*specGroup) pruneFunc {
	specs := allSpecs(groups)
	include := w.include
	exclude := w.exclude
	return func(dir string) bool {
		dirSlash := filepath.ToSlash(dir)
		for _, m := range exclude {
			if m.allDescendantsMatched(dirSlash) {
				return true
			}
		}
		if len(include) > 0 {
			useful := false
			for _, m := range include {
				if m.canMatchDescendant(dirSlash) {
					useful = true
					break
				}
			}
			if !useful {
				return true
			}
		}
		for _, spec := range specs {
			if rel, ok := relUnder(spec.rootSlash, dirSlash); ok {
				if rel == "" {
					return false
				}
				if spec.matcher.canMatchDescendant(rel) {
					return false
				}
				continue
			}
			if _, ok := relUnder(dirSlash, spec.rootSlash); ok {
				return false
			}
		}
		return true
	}
}

func (w *Watcher) updatePatterns(oldGroups, newGroups []*specGroup) error {
	oldRoots := backendRoots(oldGroups)
	newRoots := backendRoots(newGroups)
	pruneNew := w.buildPrune(newGroups)
	pruneOld := w.buildPrune(oldGroups)
	added, removed, retained := diffRoots(oldRoots, newRoots)
	var unwatched []string
	for _, root := range removed {
		if err := w.be.unwatch(root); err != nil {
			for _, back := range unwatched {
				_ = w.be.watch(back, pruneOld)
			}
			return fmt.Errorf("unwatch %q: %w", root, err)
		}
		unwatched = append(unwatched, root)
	}
	var watched []string
	rollback := func() {
		for _, root := range watched {
			_ = w.be.unwatch(root)
		}
		for _, root := range removed {
			_ = w.be.watch(root, pruneOld)
		}
	}
	for _, root := range added {
		if err := w.be.watch(root, pruneNew); err != nil {
			rollback()
			return fmt.Errorf("watch %q: %w", root, err)
		}
		watched = append(watched, root)
	}
	for _, root := range retained {
		if err := w.be.refresh(root, pruneNew); err != nil {
			rollback()
			return fmt.Errorf("refresh %q: %w", root, err)
		}
	}
	w.specs.Store(&specSet{groups: newGroups})
	return nil
}

func backendRoots(groups []*specGroup) map[string]struct{} {
	set := make(map[string]struct{})
	for _, g := range groups {
		for _, spec := range g.specs {
			set[existingDirRoot(spec.root)] = struct{}{}
		}
	}
	roots := make([]string, 0, len(set))
	for root := range set {
		roots = append(roots, root)
	}
	sort.Strings(roots)
	out := make(map[string]struct{}, len(roots))
	for _, root := range roots {
		if coveredByAny(root, roots) {
			continue
		}
		out[root] = struct{}{}
	}
	return out
}

func coveredByAny(root string, roots []string) bool {
	for _, other := range roots {
		if other == root {
			continue
		}
		if isWindows {
			rel, err := filepath.Rel(other, root)
			if err != nil {
				continue
			}
			if rel == "." {
				continue
			}
			if rel != ".." && !strings.HasPrefix(rel, ".."+pathSeparator) {
				return true
			}
			continue
		}
		if isPathUnder(other, root) {
			return true
		}
	}
	return false
}

func diffRoots(oldRoots, newRoots map[string]struct{}) (added, removed, retained []string) {
	for root := range newRoots {
		if _, ok := oldRoots[root]; ok {
			retained = append(retained, root)
		} else {
			added = append(added, root)
		}
	}
	for root := range oldRoots {
		if _, ok := newRoots[root]; !ok {
			removed = append(removed, root)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	sort.Strings(retained)
	return added, removed, retained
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
	snap := w.specs.Load()
	if snap == nil {
		return false
	}
	for _, group := range snap.groups {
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
	ev := newEvent(raw)
	if w.filter != nil && !w.filter(ev) {
		return Event{}, false
	}
	return ev, true
}

func (w *Watcher) translateCore(raw rawEvent) (Event, bool) {
	if !w.accept(raw) {
		return Event{}, false
	}
	return newEvent(raw), true
}

func newEvent(raw rawEvent) Event {
	return Event{
		Kind:  raw.kind,
		Path:  raw.path,
		IsDir: raw.isDir,
		Time:  time.Now().UTC(),
	}
}

func (w *Watcher) accept(raw rawEvent) bool {
	if w.kinds != nil && !w.kinds[raw.kind] {
		return false
	}
	slash := filepath.ToSlash(raw.path)
	if !w.matchSpecs(slash) {
		return false
	}
	if len(w.include) > 0 {
		matched := false
		for _, m := range w.include {
			if m.match(slash) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, m := range w.exclude {
		if m.match(slash) {
			return false
		}
	}
	return true
}

type pendingKey struct {
	path string
	kind EventKind
}

type pendingEvent struct {
	ev  Event
	seq uint64
}

type coalescer struct {
	debounce time.Duration
	pending  map[pendingKey]int
	entries  []pendingEvent
	seq      uint64
	timer    *time.Timer
	timerC   <-chan time.Time
}

func (c *coalescer) add(ev Event) {
	key := pendingKey{path: ev.Path, kind: ev.Kind}
	if idx, ok := c.pending[key]; ok {
		c.entries[idx].ev = ev
	} else {
		c.seq++
		c.pending[key] = len(c.entries)
		c.entries = append(c.entries, pendingEvent{ev: ev, seq: c.seq})
	}
	if c.timerC == nil {
		if c.timer == nil {
			c.timer = time.NewTimer(c.debounce)
		} else {
			c.timer.Reset(c.debounce)
		}
		c.timerC = c.timer.C
	} else {
		c.timer.Reset(c.debounce)
	}
}

func (c *coalescer) take() []Event {
	if len(c.entries) == 0 {
		return nil
	}
	sort.Slice(c.entries, func(i, j int) bool { return c.entries[i].seq < c.entries[j].seq })
	out := make([]Event, len(c.entries))
	for i := range c.entries {
		out[i] = c.entries[i].ev
	}
	clear(c.pending)
	clear(c.entries)
	c.entries = c.entries[:0]
	c.timerC = nil
	return out
}

func (w *Watcher) pump() {
	eventsCh := w.be.events()
	errorsCh := w.be.errors()
	c := &coalescer{debounce: w.debounce}
	if w.debounce > 0 {
		c.pending = make(map[pendingKey]int)
	}
	send := func(ev Event) {
		select {
		case w.out <- ev:
		case <-w.done:
		}
	}
	flush := func(final bool) {
		for _, ev := range c.take() {
			if final {
				select {
				case w.out <- ev:
				default:
				}
			} else {
				send(ev)
			}
		}
	}
	handle := func(raw rawEvent) {
		var ev Event
		var ok bool
		if w.filter == nil {
			ev, ok = w.translateCore(raw)
		} else {
			ev, ok = w.translate(raw)
		}
		if !ok {
			return
		}
		if w.debounce <= 0 {
			send(ev)
			return
		}
		c.add(ev)
	}
	for {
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
			select {
			case w.errs <- err:
			case <-w.done:
			}
		case raw := <-w.inject:
			handle(raw)
		case <-c.timerC:
			flush(false)
		case <-w.done:
			flush(true)
			return
		}
	}
}

func (w *Watcher) emitInitial(groups []*specGroup) {
	prune := w.buildPrune(w.snapshotGroups())
	found := make(map[string]bool)
	for _, group := range groups {
		for _, spec := range group.specs {
			root := spec.root
			info, err := os.Stat(root)
			if err != nil {
				if !errors.Is(err, fs.ErrNotExist) {
					w.reportError(fmt.Errorf("scan initial path %q: %w", root, err))
				}
				continue
			}
			if !info.IsDir() {
				if spec.match(filepath.ToSlash(root)) {
					found[filepath.Clean(root)] = false
				}
				continue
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
					w.reportError(fmt.Errorf("scan initial path %q: %w", path, err))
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
				w.reportError(fmt.Errorf("scan initial path %q: %w", root, walkErr))
			}
		}
	}
	paths := make([]string, 0, len(found))
	for path := range found {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		select {
		case w.inject <- rawEvent{path: path, kind: Create, isDir: found[path]}:
		case <-w.done:
			return
		}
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
	case <-w.done:
	}
}
