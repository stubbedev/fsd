package fsd

import (
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	eventCreateName = "create"
	eventModifyName = "modify"
	eventDeleteName = "delete"
	eventUnknown    = "unknown"
)

type EventKind uint8

const (
	Create EventKind = iota + 1
	Modify
	Delete
)

func (k EventKind) String() string {
	switch k {
	case Create:
		return eventCreateName
	case Modify:
		return eventModifyName
	case Delete:
		return eventDeleteName
	default:
		return eventUnknown
	}
}

type Event struct {
	Kind  EventKind
	Path  string
	IsDir bool
	Time  time.Time
}

const (
	errClosedMsg   = "fsd: watcher is closed"
	errOverflowMsg = "fsd: kernel event queue overflowed"
)

var (
	ErrClosed   = errors.New(errClosedMsg)
	ErrOverflow = errors.New(errOverflowMsg)
)

type Option func(*config) error

type config struct {
	base     string
	paths    []string
	include  []string
	exclude  []string
	kinds    map[EventKind]bool
	filter   func(Event) bool
	debounce time.Duration
	initial  bool
	buffer   int
}

func WithBaseDir(dir string) Option {
	return func(c *config) error {
		abs, err := filepath.Abs(dir)
		if err != nil {
			return fmt.Errorf("resolve base directory %q: %w", dir, err)
		}
		c.base = abs
		return nil
	}
}

func WithPaths(patterns ...string) Option {
	return func(c *config) error {
		c.paths = append(c.paths, patterns...)
		return nil
	}
}

func WithInclude(patterns ...string) Option {
	return func(c *config) error {
		c.include = append(c.include, patterns...)
		return nil
	}
}

func WithExclude(patterns ...string) Option {
	return func(c *config) error {
		c.exclude = append(c.exclude, patterns...)
		return nil
	}
}

const (
	errNoKindsMsg       = "fsd: WithKinds requires at least one kind"
	errUnknownKindMsg   = "fsd: unknown event kind"
	errNilFilterMsg     = "fsd: WithFilter requires a non-nil function"
	errNegativeDebounce = "fsd: debounce duration must not be negative"
	errBufferSizeMsg    = "fsd: buffer size must be positive"
)

func WithKinds(kinds ...EventKind) Option {
	return func(c *config) error {
		if len(kinds) == 0 {
			return errors.New(errNoKindsMsg)
		}
		if c.kinds == nil {
			c.kinds = make(map[EventKind]bool, len(kinds))
		}
		for _, k := range kinds {
			if k < Create || k > Delete {
				return errors.New(errUnknownKindMsg)
			}
			c.kinds[k] = true
		}
		return nil
	}
}

func WithFilter(fn func(Event) bool) Option {
	return func(c *config) error {
		if fn == nil {
			return errors.New(errNilFilterMsg)
		}
		prev := c.filter
		if prev == nil {
			c.filter = fn
		} else {
			c.filter = func(ev Event) bool { return prev(ev) && fn(ev) }
		}
		return nil
	}
}

func WithDebounce(d time.Duration) Option {
	return func(c *config) error {
		if d < 0 {
			return errors.New(errNegativeDebounce)
		}
		c.debounce = d
		return nil
	}
}

func WithInitialEvents() Option {
	return func(c *config) error {
		c.initial = true
		return nil
	}
}

const defaultBufferSize = 1024

func WithBuffer(n int) Option {
	return func(c *config) error {
		if n <= 0 {
			return errors.New(errBufferSizeMsg)
		}
		c.buffer = n
		return nil
	}
}

const (
	slashSep       = "/"
	backslashSep   = "\\"
	doubleStar     = "**"
	currentDirSeg  = "."
	parentDirSeg   = ".."
	metaChars      = "*?["
	braceOpenChar  = '{'
	braceCloseChar = '}'
	braceCommaChar = ','
	globStarChar   = '*'
	globAnyChar    = '?'
	globOpenChar   = '['
	globCloseChar  = ']'
	globNegChar    = '!'
	globNegCaret   = '^'
	globEscapeChar = '\\'
	globRangeChar  = '-'
)

const (
	errEmptyWatchPattern   = "fsd: empty watch pattern"
	errEmptyFilterPattern  = "fsd: empty filter pattern"
	errDanglingEscape      = "fsd: dangling escape in pattern"
	errDanglingClassEscape = "fsd: dangling escape in character class"
	errUnterminatedClass   = "fsd: unterminated character class"
	errTooManyBraces       = "fsd: glob brace expansion produces too many patterns"
	errPatternTooDeep      = "fsd: glob pattern has too many segments"
	maxBraceExpansions     = 1024
	maxPatternSegments     = 128
	setWords               = maxPatternSegments / 64
)

type stateSet [setWords]uint64

func (s *stateSet) set(i int)     { s[i>>6] |= 1 << (uint(i) & 63) }
func (s stateSet) has(i int) bool { return s[i>>6]&(1<<(uint(i)&63)) != 0 }
func (s *stateSet) or(other stateSet) {
	s[0] |= other[0]
	s[1] |= other[1]
}

func (s stateSet) anyBelow(n int) bool {
	if n <= 0 {
		return false
	}
	for w, word := range s {
		avail := n - w*64
		if avail <= 0 {
			return false
		}
		if avail >= 64 {
			if word != 0 {
				return true
			}
			continue
		}
		if word&((uint64(1)<<uint(avail))-1) != 0 {
			return true
		}
	}
	return false
}

type globPattern struct {
	segs          []patSeg
	closed        []stateSet
	universalFrom int
	universal     bool
	single        bool
	words         int
}

type pathMatcher struct {
	alts []globPattern
}

type patSeg struct {
	doubleStar bool
	literal    bool
	lit        string
	sm         *segmentMatcher
}

func hasMeta(s string) bool {
	return strings.ContainsAny(s, metaChars)
}

func compileSegment(raw string) (*segmentMatcher, error) {
	if !hasMeta(raw) {
		lit, err := unescapePattern(raw)
		if err != nil {
			return nil, err
		}
		return &segmentMatcher{literal: true, lit: lit}, nil
	}
	runes := []rune(raw)
	tokens := make([]segToken, 0, len(runes))
	for i := 0; i < len(runes); i++ {
		switch r := runes[i]; r {
		case globStarChar:
			if len(tokens) > 0 && tokens[len(tokens)-1].kind == tokStar {
				continue
			}
			tokens = append(tokens, segToken{kind: tokStar})
		case globAnyChar:
			tokens = append(tokens, segToken{kind: tokAny})
		case globOpenChar:
			class, next, err := parseClass(runes, i+1)
			if err != nil {
				return nil, err
			}
			tokens = append(tokens, segToken{kind: tokClass, class: class})
			i = next
		case globEscapeChar:
			if i+1 >= len(runes) {
				return nil, errors.New(errDanglingEscape)
			}
			i++
			tokens = append(tokens, segToken{kind: tokLiteral, r: foldRune(runes[i])})
		default:
			tokens = append(tokens, segToken{kind: tokLiteral, r: foldRune(r)})
		}
	}
	return &segmentMatcher{tokens: tokens}, nil
}

func unescapePattern(s string) (string, error) {
	if !strings.ContainsRune(s, globEscapeChar) {
		return s, nil
	}
	var b strings.Builder
	escaped := false
	for _, r := range s {
		if !escaped && r == globEscapeChar {
			escaped = true
			continue
		}
		b.WriteRune(r)
		escaped = false
	}
	if escaped {
		return "", errors.New(errDanglingEscape)
	}
	return b.String(), nil
}

type tokKind uint8

const (
	tokLiteral tokKind = iota
	tokAny
	tokStar
	tokClass
)

type segToken struct {
	kind  tokKind
	r     rune
	class segClass
}

type segClass struct {
	neg    bool
	ranges [][2]rune
}

type segmentMatcher struct {
	literal bool
	lit     string
	tokens  []segToken
}

func parseClass(runes []rune, start int) (segClass, int, error) {
	var class segClass
	i := start
	if i < len(runes) && (runes[i] == globNegChar || runes[i] == globNegCaret) {
		class.neg = true
		i++
	}
	first := true
	for i < len(runes) {
		if runes[i] == globCloseChar && !first {
			return class, i, nil
		}
		first = false
		r := runes[i]
		if r == globEscapeChar {
			if i+1 >= len(runes) {
				return class, i, errors.New(errDanglingClassEscape)
			}
			i++
			r = runes[i]
		}
		lo := foldRune(r)
		hi := lo
		if i+2 < len(runes) && runes[i+1] == globRangeChar && runes[i+2] != globCloseChar {
			i += 2
			r2 := runes[i]
			if r2 == globEscapeChar {
				if i+1 >= len(runes) {
					return class, i, errors.New(errDanglingClassEscape)
				}
				i++
				r2 = runes[i]
			}
			hi = foldRune(r2)
		}
		class.ranges = append(class.ranges, [2]rune{lo, hi})
		i++
	}
	return class, i, errors.New(errUnterminatedClass)
}

func (c segClass) contains(r rune) bool {
	found := false
	for _, rng := range c.ranges {
		if r >= rng[0] && r <= rng[1] {
			found = true
			break
		}
	}
	if c.neg {
		return !found
	}
	return found
}

func (sm *segmentMatcher) match(name string) bool {
	if sm.literal {
		if isWindows {
			return strings.EqualFold(sm.lit, name)
		}
		return sm.lit == name
	}
	ti := 0
	pos := 0
	starTi := -1
	starPos := -1
	for pos < len(name) {
		if ti < len(sm.tokens) && sm.tokens[ti].kind == tokStar {
			starTi = ti
			starPos = pos
			ti++
			continue
		}
		r, size := utf8.DecodeRuneInString(name[pos:])
		r = foldRune(r)
		if ti < len(sm.tokens) && tokenMatch(sm.tokens[ti], r) {
			ti++
			pos += size
			continue
		}
		if starTi < 0 {
			return false
		}
		if starPos >= len(name) {
			return false
		}
		_, adv := utf8.DecodeRuneInString(name[starPos:])
		starPos += adv
		ti = starTi + 1
		pos = starPos
	}
	for ti < len(sm.tokens) && sm.tokens[ti].kind == tokStar {
		ti++
	}
	return ti == len(sm.tokens)
}

func tokenMatch(t segToken, r rune) bool {
	switch t.kind {
	case tokAny, tokStar:
		return true
	case tokLiteral:
		return t.r == r
	case tokClass:
		return t.class.contains(r)
	default:
		return false
	}
}

func compileMatcher(patterns []string) (*pathMatcher, error) {
	m := &pathMatcher{alts: make([]globPattern, 0, len(patterns))}
	for _, pattern := range patterns {
		segs, err := compileGlobSegments(pattern)
		if err != nil {
			return nil, fmt.Errorf("compile pattern %q: %w", pattern, err)
		}
		universalFrom := len(segs)
		for i := range slices.Backward(segs) {
			if !segs[i].doubleStar {
				break
			}
			universalFrom = i
		}
		universal := len(segs) > 0 && universalFrom == 0
		m.alts = append(m.alts, globPattern{
			segs:          segs,
			closed:        buildClosed(segs),
			universalFrom: universalFrom,
			universal:     universal,
			single:        len(segs) == 1 && !segs[0].doubleStar,
			words:         (len(segs) + 1 + 63) / 64,
		})
	}
	return m, nil
}

func compileGlobSegments(pattern string) ([]patSeg, error) {
	parts := splitSlashSegments(pattern)
	if len(parts) >= maxPatternSegments {
		return nil, errors.New(errPatternTooDeep)
	}
	segs := make([]patSeg, 0, len(parts))
	for _, p := range parts {
		if p == doubleStar {
			segs = append(segs, patSeg{doubleStar: true})
			continue
		}
		sm, err := compileSegment(p)
		if err != nil {
			return nil, err
		}
		segs = append(segs, patSeg{literal: sm.literal, lit: sm.lit, sm: sm})
	}
	return segs, nil
}

func (s patSeg) match(name string) bool {
	if s.doubleStar {
		return true
	}
	if s.literal {
		if isWindows {
			return strings.EqualFold(s.lit, name)
		}
		return s.lit == name
	}
	return s.sm.match(name)
}

func buildClosed(segs []patSeg) []stateSet {
	closed := make([]stateSet, len(segs)+1)
	last := len(segs)
	closed[last].set(last)
	for i := last - 1; i >= 0; i-- {
		closed[i].set(i)
		if segs[i].doubleStar {
			closed[i].or(closed[i+1])
		}
	}
	return closed
}

func (p globPattern) initial() stateSet {
	return p.closed[0]
}

func (p globPattern) step(cur stateSet, name string) stateSet {
	var next stateSet
	for w := 0; w < len(cur) && w < p.words; w++ {
		word := cur[w]
		for word != 0 {
			tz := bits.TrailingZeros64(word)
			word &= word - 1
			i := w*64 + tz
			if i >= len(p.segs) {
				continue
			}
			if p.segs[i].doubleStar {
				next.or(p.closed[i])
			} else if p.segs[i].match(name) {
				next.or(p.closed[i+1])
			}
		}
	}
	return next
}

type slashSegments struct {
	s   string
	pos int
}

func (it *slashSegments) next() (string, bool) {
	for it.pos < len(it.s) && it.s[it.pos] == slashSep[0] {
		it.pos++
	}
	if it.pos >= len(it.s) {
		return "", false
	}
	start := it.pos
	for it.pos < len(it.s) && it.s[it.pos] != slashSep[0] {
		it.pos++
	}
	return it.s[start:it.pos], true
}

func (p globPattern) run(s string) stateSet {
	cur := p.initial()
	it := slashSegments{s: s}
	for {
		name, ok := it.next()
		if !ok {
			return cur
		}
		cur = p.step(cur, name)
		if cur == (stateSet{}) {
			return cur
		}
	}
}

func (p globPattern) match(s string) bool {
	if p.universal {
		return true
	}
	if p.single {
		if s == "" || strings.IndexByte(s, slashSep[0]) >= 0 {
			return false
		}
		return p.segs[0].match(s)
	}
	return p.run(s).has(len(p.segs))
}

func (p globPattern) canMatchDescendant(s string) bool {
	if p.universal {
		return true
	}
	return p.run(s).anyBelow(len(p.segs))
}

func (p globPattern) allDescendantsMatched(s string) bool {
	if p.universal {
		return true
	}
	cur := p.run(s)
	for i := p.universalFrom; i < len(p.segs); i++ {
		if cur.has(i) {
			return true
		}
	}
	return false
}

func (m *pathMatcher) match(s string) bool {
	for _, alt := range m.alts {
		if alt.match(s) {
			return true
		}
	}
	return false
}

func (m *pathMatcher) canMatchDescendant(s string) bool {
	for _, alt := range m.alts {
		if alt.canMatchDescendant(s) {
			return true
		}
	}
	return false
}

func (m *pathMatcher) allDescendantsMatched(s string) bool {
	for _, alt := range m.alts {
		if alt.allDescendantsMatched(s) {
			return true
		}
	}
	return false
}

func expandBraces(pattern string) ([]string, error) {
	open, closeIdx, parts := firstBraceGroup(pattern)
	if open < 0 {
		return []string{pattern}, nil
	}
	prefix, suffix := pattern[:open], pattern[closeIdx+1:]
	var out []string
	for _, part := range parts {
		inner, err := expandBraces(part)
		if err != nil {
			return nil, err
		}
		for _, ip := range inner {
			expanded, err := expandBraces(prefix + ip + suffix)
			if err != nil {
				return nil, err
			}
			out = append(out, expanded...)
			if len(out) > maxBraceExpansions {
				return nil, errors.New(errTooManyBraces)
			}
		}
	}
	return out, nil
}

func firstBraceGroup(pattern string) (open, closeIdx int, parts []string) {
	for start := range len(pattern) {
		if pattern[start] != braceOpenChar || (start > 0 && pattern[start-1] == globEscapeChar) {
			continue
		}
		depth := 0
		var commaPositions []int
		end := -1
		for i := start; i < len(pattern); i++ {
			switch pattern[i] {
			case globEscapeChar:
				i++
			case braceOpenChar:
				depth++
			case braceCloseChar:
				depth--
				if depth == 0 {
					end = i
				}
			case braceCommaChar:
				if depth == 1 {
					commaPositions = append(commaPositions, i)
				}
			}
			if end >= 0 {
				break
			}
		}
		if end < 0 || len(commaPositions) == 0 {
			continue
		}
		last := start + 1
		for _, pos := range commaPositions {
			parts = append(parts, pattern[last:pos])
			last = pos + 1
		}
		parts = append(parts, pattern[last:end])
		return start, end, parts
	}
	return -1, -1, nil
}

const (
	windowsDriveColonLen = 2
	windowsDriveAbsLen   = 3
	asciiLowerA          = 'a'
	asciiLowerZ          = 'z'
	asciiUpperA          = 'A'
	asciiUpperZ          = 'Z'
)

func isAbsSlash(p string) bool {
	if strings.HasPrefix(p, slashSep) {
		return true
	}
	return len(p) >= windowsDriveAbsLen && isAlpha(p[0]) && p[1] == ':' && p[2] == '/'
}

func isAlpha(b byte) bool {
	return (b >= asciiLowerA && b <= asciiLowerZ) || (b >= asciiUpperA && b <= asciiUpperZ)
}

func splitAbsSlash(p string) (root string, segs []string) {
	if strings.HasPrefix(p, slashSep) {
		root = slashSep
		p = p[1:]
	} else if len(p) >= windowsDriveAbsLen && isAlpha(p[0]) && p[1] == ':' && p[2] == '/' {
		root = p[:windowsDriveAbsLen]
		p = p[windowsDriveAbsLen:]
	} else if len(p) >= windowsDriveColonLen && isAlpha(p[0]) && p[1] == ':' {
		root = p[:windowsDriveColonLen] + slashSep
		p = ""
	}
	for s := range strings.SplitSeq(p, slashSep) {
		if s != "" {
			segs = append(segs, s)
		}
	}
	return root, segs
}

func joinAbsSlash(root string, segs []string) string {
	if root == "" {
		root = slashSep
	}
	if len(segs) == 0 {
		return root
	}
	if strings.HasSuffix(root, slashSep) {
		return root + strings.Join(segs, slashSep)
	}
	return root + slashSep + strings.Join(segs, slashSep)
}

func splitSlashSegments(p string) []string {
	parts := strings.Split(p, slashSep)
	out := make([]string, 0, len(parts))
	for _, s := range parts {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func normalizeAbsPattern(alt, baseSlash string) (root string, segs []string) {
	if isWindows {
		alt = strings.ReplaceAll(alt, backslashSep, slashSep)
	}
	baseRoot, baseSegs := splitAbsSlash(baseSlash)
	if isAbsSlash(alt) {
		root, _ = splitAbsSlash(alt)
	} else {
		root = baseRoot
		segs = append([]string(nil), baseSegs...)
	}
	for s := range strings.SplitSeq(alt, slashSep) {
		switch s {
		case "", currentDirSeg:
			continue
		case parentDirSeg:
			if len(segs) > 0 {
				segs = segs[:len(segs)-1]
			}
		default:
			segs = append(segs, s)
		}
	}
	return root, segs
}

func relUnder(rootSlash, pathSlash string) (string, bool) {
	if isWindows {
		return relUnderEqualFold(rootSlash, pathSlash)
	}
	if pathSlash == rootSlash {
		return "", true
	}
	if rootSlash == slashSep {
		if strings.HasPrefix(pathSlash, slashSep) {
			return pathSlash[1:], true
		}
		return "", false
	}
	if strings.HasSuffix(rootSlash, slashSep) {
		if strings.HasPrefix(pathSlash, rootSlash) {
			return pathSlash[len(rootSlash):], true
		}
		return "", false
	}
	if len(pathSlash) > len(rootSlash) && pathSlash[len(rootSlash)] == slashSep[0] && strings.HasPrefix(pathSlash, rootSlash) {
		return pathSlash[len(rootSlash)+1:], true
	}
	return "", false
}

func relUnderEqualFold(rootSlash, pathSlash string) (string, bool) {
	if len(pathSlash) == len(rootSlash) && strings.EqualFold(pathSlash, rootSlash) {
		return "", true
	}
	if rootSlash == slashSep {
		if strings.HasPrefix(pathSlash, slashSep) {
			return pathSlash[1:], true
		}
		return "", false
	}
	if strings.HasSuffix(rootSlash, slashSep) {
		if len(pathSlash) >= len(rootSlash) && strings.EqualFold(pathSlash[:len(rootSlash)], rootSlash) {
			return pathSlash[len(rootSlash):], true
		}
		return "", false
	}
	if len(pathSlash) > len(rootSlash) && pathSlash[len(rootSlash)] == slashSep[0] && strings.EqualFold(pathSlash[:len(rootSlash)], rootSlash) {
		return pathSlash[len(rootSlash)+1:], true
	}
	return "", false
}

type watchSpec struct {
	rootSlash string
	root      string
	matcher   *pathMatcher
}

func (s *watchSpec) match(pathSlash string) bool {
	rel, ok := relUnder(s.rootSlash, pathSlash)
	if !ok || rel == "" {
		return false
	}
	return s.matcher.match(rel)
}

func compileWatchPattern(raw, baseSlash string) ([]*watchSpec, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New(errEmptyWatchPattern)
	}
	alts, err := expandBraces(raw)
	if err != nil {
		return nil, err
	}
	specs := make([]*watchSpec, 0, len(alts))
	for _, alt := range alts {
		rootMarker, segs := normalizeAbsPattern(alt, baseSlash)
		prefix := 0
		for prefix < len(segs) && !hasMeta(segs[prefix]) {
			prefix++
		}
		if prefix == len(segs) {
			fullSlash := joinAbsSlash(rootMarker, segs)
			info, statErr := os.Stat(filepath.FromSlash(fullSlash))
			switch {
			case statErr == nil && info.IsDir():
				spec, err := makeWatchSpec(fullSlash, []string{doubleStar})
				if err != nil {
					return nil, err
				}
				specs = append(specs, spec)
			case statErr == nil:
				parent := joinAbsSlash(rootMarker, segs[:len(segs)-1])
				spec, err := makeWatchSpec(parent, []string{segs[len(segs)-1]})
				if err != nil {
					return nil, err
				}
				specs = append(specs, spec)
			default:
				if len(segs) == 0 {
					spec, err := makeWatchSpec(fullSlash, []string{doubleStar})
					if err != nil {
						return nil, err
					}
					specs = append(specs, spec)
					continue
				}
				parent := joinAbsSlash(rootMarker, segs[:len(segs)-1])
				base := segs[len(segs)-1]
				spec, err := makeWatchSpec(parent, []string{base, base + slashSep + doubleStar})
				if err != nil {
					return nil, err
				}
				specs = append(specs, spec)
			}
			continue
		}
		rootSlash := joinAbsSlash(rootMarker, segs[:prefix])
		relPattern := strings.Join(segs[prefix:], slashSep)
		spec, err := makeWatchSpec(rootSlash, []string{relPattern})
		if err != nil {
			return nil, err
		}
		specs = append(specs, spec)
	}
	return specs, nil
}

func makeWatchSpec(rootSlash string, relPatterns []string) (*watchSpec, error) {
	matcher, err := compileMatcher(relPatterns)
	if err != nil {
		return nil, err
	}
	rootSlash = strings.TrimSuffix(rootSlash, slashSep)
	if rootSlash == "" {
		rootSlash = slashSep
	}
	return &watchSpec{
		rootSlash: rootSlash,
		root:      filepath.FromSlash(rootSlash),
		matcher:   matcher,
	}, nil
}

func compileFilterPatterns(raws []string, baseSlash string) ([]*pathMatcher, error) {
	out := make([]*pathMatcher, 0, len(raws))
	for _, raw := range raws {
		if strings.TrimSpace(raw) == "" {
			return nil, errors.New(errEmptyFilterPattern)
		}
		alts, err := expandBraces(raw)
		if err != nil {
			return nil, err
		}
		patterns := make([]string, 0, len(alts))
		for _, alt := range alts {
			rootMarker, segs := normalizeAbsPattern(alt, baseSlash)
			prefix := strings.TrimSuffix(rootMarker, slashSep)
			if prefix != "" {
				segs = append([]string{prefix}, segs...)
			}
			patterns = append(patterns, strings.Join(segs, slashSep))
		}
		m, err := compileMatcher(patterns)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}
