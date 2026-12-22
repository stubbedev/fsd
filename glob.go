package fsd

import (
	"errors"
	"fmt"
	"math/bits"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	slashSep       = "/"
	doubleStar     = "**"
	currentDirSeg  = "."
	parentDirSeg   = ".."
	windowsEscapes = "[]{}"
	literalEscapes = "\\*?[]{}"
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
	stateWordBits          = 64
	stateWordShift         = 6
	stateWordMask          = stateWordBits - 1
	setWords               = maxPatternSegments / stateWordBits
	classRangeSpan         = 2
	errCompilePattern      = "compile pattern %q: %w"
)

type stateSet [setWords]uint64

func (s *stateSet) set(i int)     { s[i>>stateWordShift] |= 1 << (uint(i) & stateWordMask) }
func (s stateSet) has(i int) bool { return s[i>>stateWordShift]&(1<<(uint(i)&stateWordMask)) != 0 }
func (s *stateSet) or(other stateSet) {
	for i := range s {
		s[i] |= other[i]
	}
}

func (s stateSet) anyBelow(n int) bool {
	if n <= 0 {
		return false
	}
	for w, word := range s {
		avail := n - w*stateWordBits
		if avail <= 0 {
			return false
		}
		if avail >= stateWordBits {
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
	sm         *segmentMatcher
}

func hasMeta(s string) bool {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case globEscapeChar:
			i++
		case globStarChar, globAnyChar, globOpenChar:
			return true
		}
	}
	return false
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

type runeRange struct {
	lo, hi rune
}

type segClass struct {
	neg    bool
	ranges []runeRange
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
		if i+classRangeSpan < len(runes) && runes[i+1] == globRangeChar && runes[i+classRangeSpan] != globCloseChar {
			i += classRangeSpan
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
		class.ranges = append(class.ranges, runeRange{lo: lo, hi: hi})
		i++
	}
	return class, i, errors.New(errUnterminatedClass)
}

func (c segClass) contains(r rune) bool {
	found := false
	for _, rng := range c.ranges {
		if r >= rng.lo && r <= rng.hi {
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
			return nil, fmt.Errorf(errCompilePattern, pattern, err)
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
			words:         (len(segs) + stateWordBits) / stateWordBits,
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
		segs = append(segs, patSeg{sm: sm})
	}
	return segs, nil
}

func (s patSeg) match(name string) bool {
	if s.doubleStar {
		return true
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
			i := w*stateWordBits + tz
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

func (m *pathMatcher) deep() bool {
	return slices.ContainsFunc(m.alts, func(alt globPattern) bool {
		return len(alt.segs) > 1 || len(alt.segs) == 1 && alt.segs[0].doubleStar
	})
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
	driveColon           = ':'
	asciiLowerA          = 'a'
	asciiLowerZ          = 'z'
	asciiUpperA          = 'A'
	asciiUpperZ          = 'Z'
)

func isAlpha(b byte) bool {
	return (b >= asciiLowerA && b <= asciiLowerZ) || (b >= asciiUpperA && b <= asciiUpperZ)
}

func cutAbsRoot(p string) (root, rest string) {
	switch {
	case strings.HasPrefix(p, slashSep):
		return slashSep, p[len(slashSep):]
	case len(p) >= windowsDriveColonLen && isAlpha(p[0]) && p[1] == driveColon:
		return p[:windowsDriveColonLen] + slashSep, strings.TrimPrefix(p[windowsDriveColonLen:], slashSep)
	default:
		return "", p
	}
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

func Literal(path string) string {
	slash := filepath.ToSlash(path)
	if !strings.ContainsAny(slash, literalEscapes) {
		return slash
	}
	var b strings.Builder
	b.Grow(len(slash) + len(slash)/8)
	for i := range len(slash) {
		if strings.IndexByte(literalEscapes, slash[i]) >= 0 {
			b.WriteByte(globEscapeChar)
		}
		b.WriteByte(slash[i])
	}
	return b.String()
}

func joinLiteralSlash(root string, segs []string) (string, error) {
	lits := make([]string, len(segs))
	for i, seg := range segs {
		lit, err := unescapePattern(seg)
		if err != nil {
			return "", err
		}
		lits[i] = lit
	}
	return joinAbsSlash(root, lits), nil
}

func windowsSeparators(p string) string {
	if !strings.ContainsRune(p, globEscapeChar) {
		return p
	}
	var b strings.Builder
	b.Grow(len(p))
	for i := 0; i < len(p); i++ {
		if p[i] != globEscapeChar {
			b.WriteByte(p[i])
			continue
		}
		if i+1 < len(p) && strings.IndexByte(windowsEscapes, p[i+1]) >= 0 {
			b.WriteByte(p[i])
			b.WriteByte(p[i+1])
			i++
			continue
		}
		b.WriteString(slashSep)
	}
	return b.String()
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
		alt = windowsSeparators(alt)
	}
	root, rest := cutAbsRoot(alt)
	if root == "" {
		root, rest = cutAbsRoot(baseSlash)
		rest += slashSep + alt
	}
	for s := range strings.SplitSeq(rest, slashSep) {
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

type watchSpec struct {
	rootSlash   string
	root        string
	matcher     *pathMatcher
	deep        bool
	literalFile string
	existing    existingDir
}

func (s *watchSpec) needsSubtree() bool {
	return s.deep || !samePath(s.existing.path, filepath.Clean(s.root))
}

func (s *watchSpec) region() watchRegion {
	root := filepath.Clean(s.root)
	switch {
	case !samePath(s.existing.path, root):
		return watchRegion{path: nextToward(s.existing.path, root), kind: regionTree}
	case s.literalFile != "":
		return watchRegion{path: filepath.Join(root, s.literalFile), kind: regionFile}
	case s.deep:
		return watchRegion{path: root, kind: regionTree}
	default:
		return watchRegion{path: root, kind: regionDir}
	}
}

func nextToward(ancestor, path string) string {
	rest := strings.TrimLeft(path[len(ancestor):], string(filepath.Separator))
	if i := strings.IndexByte(rest, filepath.Separator); i >= 0 {
		rest = rest[:i]
	}
	return filepath.Join(ancestor, rest)
}

func (s *watchSpec) match(pathSlash string) bool {
	rel, ok := relUnder(s.rootSlash, pathSlash, slashSep[0])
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
			fullSlash, err := joinLiteralSlash(rootMarker, segs)
			if err != nil {
				return nil, err
			}
			info, direct, statErr := statDirect(filepath.FromSlash(fullSlash))
			switch {
			case statErr == nil && info.IsDir():
				spec, err := makeWatchSpec(fullSlash, []string{doubleStar})
				if err != nil {
					return nil, err
				}
				spec.existing = existingDir{path: filepath.Clean(spec.root), direct: direct}
				specs = append(specs, spec)
			case statErr == nil:
				parent, err := joinLiteralSlash(rootMarker, segs[:len(segs)-1])
				if err != nil {
					return nil, err
				}
				spec, err := makeWatchSpec(parent, []string{segs[len(segs)-1]})
				if err != nil {
					return nil, err
				}
				spec.literalFile = filepath.Base(fullSlash)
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
				parent, err := joinLiteralSlash(rootMarker, segs[:len(segs)-1])
				if err != nil {
					return nil, err
				}
				base := segs[len(segs)-1]
				spec, err := makeWatchSpec(parent, []string{base, base + slashSep + doubleStar})
				if err != nil {
					return nil, err
				}
				spec.literalFile = filepath.Base(fullSlash)
				specs = append(specs, spec)
			}
			continue
		}
		rootSlash, err := joinLiteralSlash(rootMarker, segs[:prefix])
		if err != nil {
			return nil, err
		}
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
	return &watchSpec{
		rootSlash: rootSlash,
		root:      filepath.FromSlash(rootSlash),
		matcher:   matcher,
		deep:      matcher.deep(),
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
