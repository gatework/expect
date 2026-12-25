package scan

import (
	"bytes"
	"errors"
	"regexp"
	"slices"
	"unicode"
	"unicode/utf8"
)

// Errors returned by the constructors.
var (
	// ErrEmpty rejects an empty literal, line or conjunction.
	ErrEmpty = errors.New("scan: empty pattern")
	// ErrLineBreak rejects a line pattern containing CR or LF.
	ErrLineBreak = errors.New("scan: line pattern contains a line break")
)

type kind uint8

const (
	kindLiteral kind = iota + 1
	kindLine
	kindRegexp
	kindAll
	kindStarLiteral
	kindEcho
)

// Matcher is an immutable compiled text pattern.
type Matcher struct {
	kind        kind
	fold        bool           // case-insensitive literal or line
	lineLocal   bool           // re can never match across a '\n'
	leftContext bool           // a regexp assertion can inspect the preceding rune
	reqFold     bool           // req is lower-case ASCII compared case-insensitively
	padding     int            // trailing blanks required by Line
	lit         []byte         // literal or line text
	re          *regexp.Regexp // regexp, or the folded form of a literal
	req         []byte         // bytes every match of re contains; nil when unknown
	parts       []*Matcher     // conjunction members
	fallback    []int          // prefix lengths for command echoes
}

// Match locates a match in the searched buffer. Offsets are half-open and
// relative to the start of that buffer.
type Match struct {
	Start, End int
	// Groups holds regexp submatch offset pairs, group 0 first. It is
	// optional when only Start and End are needed. Unmatched groups
	// are -1, -1. The caller owns the slice.
	Groups []int
}

// Limits bound one search.
type Limits struct {
	// Final reports that no more input will arrive, so a trailing
	// incomplete UTF-8 sequence is searched as it is.
	Final bool
	// Window, when positive, restricts the search to the last Window bytes.
	// The window start is then treated as the start of text.
	Window int
	// After skips earlier, non-overlapping previews without creating a
	// new start of text for regexp assertions.
	After int
}

// State is per-wait search progress for one Matcher. The zero value starts
// at the beginning of the buffer.
type State struct {
	from    int
	echoLen int
	reqFrom int // no occurrence of the required literal starts before it
	parts   []State
	batch   *regexpBatch
}

// Literal matches text byte for byte, or case-insensitively when fold is set.
func Literal(text []byte, fold bool) (*Matcher, error) {
	if len(text) == 0 {
		return nil, ErrEmpty
	}
	m := &Matcher{kind: kindLiteral, lit: slices.Clone(text), fold: fold}
	if fold {
		re, err := regexp.Compile("(?i)" + regexp.QuoteMeta(string(text)))
		if err != nil {
			return nil, err
		}
		m.setRegexp(re)
	}
	return m, nil
}

const linePadding = " \t\x00"

// Line matches text as the final line of the buffer: it must start the
// buffer or follow CR or LF, and only spaces, tabs or NULs may follow it.
func Line(text []byte, fold bool) (*Matcher, error) {
	if len(text) == 0 {
		return nil, ErrEmpty
	}
	if bytes.ContainsAny(text, "\r\n") {
		return nil, ErrLineBreak
	}
	padding := len(text) - len(bytes.TrimRight(text, linePadding))
	return &Matcher{kind: kindLine, lit: slices.Clone(text), fold: fold, padding: padding}, nil
}

// Regexp searches with re, which the Matcher borrows: re must not be
// changed (for example with Longest) afterwards.
func Regexp(re *regexp.Regexp) *Matcher {
	m := &Matcher{kind: kindRegexp}
	m.setRegexp(re)
	return m
}

// StarLiteral matches what the glob "*" followed by literal text matches,
// re being that glob compiled: from the search start to the end of the
// last occurrence of lit. It finds the end with bytes.LastIndex instead of
// running re over the whole buffer; re supplies the names and serves as
// the reference.
func StarLiteral(re *regexp.Regexp, lit []byte) *Matcher {
	m := &Matcher{kind: kindStarLiteral, re: re, lit: slices.Clone(lit)}
	m.req, m.reqFold = slices.Clone(lit), false
	return m
}

// All matches when every part matches somewhere in the buffer, in any
// order. The match spans from the earliest part start to the latest end.
func All(parts ...*Matcher) (*Matcher, error) {
	if len(parts) == 0 {
		return nil, ErrEmpty
	}
	return &Matcher{kind: kindAll, parts: slices.Clone(parts)}, nil
}

// Names returns the submatch names, indexed like Match.Groups pairs; nil
// when the matcher has no named groups.
func (m *Matcher) Names() []string {
	if m.kind == kindRegexp || m.kind == kindStarLiteral {
		return m.re.SubexpNames()
	}
	return nil
}

// MatchesEmpty reports whether the pattern matches empty input.
func (m *Matcher) MatchesEmpty() bool {
	if m.kind == kindRegexp {
		return m.re.Match(nil)
	}
	return false
}

// Find returns the earliest match in buf. st records progress so a later
// Find on buf with bytes appended resumes; Reset st after consuming.
func (m *Matcher) Find(buf []byte, st *State, lim Limits) (Match, bool) {
	if lim.After > 0 && m.kind != kindAll {
		if lim.After >= len(buf) {
			return Match{}, false
		}
		if lim.After > windowStart(0, len(buf), lim.Window) {
			if m.leftContext {
				return m.nextRegexp(buf, st, lim)
			}
			lim.Window = len(buf) - lim.After
		}
	}
	switch m.kind {
	case kindLiteral:
		if m.fold {
			return m.findRegexp(buf, st, lim)
		}
		return m.findLiteral(buf, st, lim)
	case kindLine:
		return m.findLine(buf, lim.Window)
	case kindRegexp:
		return m.findRegexp(buf, st, lim)
	case kindAll:
		return m.findAll(buf, st, lim)
	case kindEcho:
		return m.findEcho(buf, st)
	case kindStarLiteral:
		return m.findStarLiteral(buf, st, lim)
	}
	return Match{}, false
}

// Hold returns the offset of the shortest suffix of buf that could still
// begin a match once more bytes arrive. Bytes before it can never be part
// of a future match. A pattern that may span lines returns 0.
func (m *Matcher) Hold(buf []byte, window int) int {
	// A sliding window can turn the middle of a previous line into
	// the start of text, changing a ^ or word-boundary assertion.
	if m.leftContext && window > 0 {
		return max(0, len(buf)-window)
	}
	switch m.kind {
	case kindLiteral:
		if m.fold && len(m.req) != len(m.lit) {
			return len(buf) - foldedPrefixSuffix(buf, m.lit)
		}
		return len(buf) - prefixSuffix(buf, m.lit, m.fold)
	case kindLine:
		return bytes.LastIndexAny(buf, "\r\n") + 1
	case kindRegexp:
		if !m.lineLocal {
			return 0
		}
		return bytes.LastIndexByte(buf, '\n') + 1
	case kindStarLiteral, kindEcho:
		return 0
	case kindAll:
		hold := len(buf)
		for _, p := range m.parts {
			hold = min(hold, p.holdPart(buf, window))
			if hold == 0 {
				break
			}
		}
		return hold
	}
	return 0
}

// holdPart also retains a completed part while the other parts of All
// are still missing. Keep the line context of regexp assertions such as
// word boundaries. Line and nested All already retain what they need.
func (m *Matcher) holdPart(buf []byte, window int) int {
	switch m.kind {
	case kindLiteral:
		if mt, ok := m.Find(buf, &State{}, Limits{}); ok {
			return mt.Start
		}
	case kindRegexp:
		if m.lineLocal {
			if mt, ok := m.Find(buf, &State{}, Limits{}); ok {
				return bytes.LastIndexByte(buf[:mt.Start], '\n') + 1
			}
		}
	case kindLine, kindStarLiteral, kindAll, kindEcho:
	}
	return m.Hold(buf, window)
}

// Reset forgets all progress; call it after the buffer was consumed.
func (s *State) Reset() {
	s.from, s.reqFrom, s.echoLen, s.batch = 0, 0, 0, nil
	for i := range s.parts {
		s.parts[i].Reset()
	}
}

func (m *Matcher) findStarLiteral(buf []byte, st *State, lim Limits) (Match, bool) {
	if !m.required(buf, st, lim.Window) {
		return Match{}, false
	}
	start := windowStart(0, len(buf), lim.Window)
	i := bytes.LastIndex(buf[start:], m.lit)
	if i < 0 {
		return Match{}, false
	}
	end := start + i + len(m.lit)
	return Match{Start: start, End: end}, true
}

func (m *Matcher) findLiteral(buf []byte, st *State, lim Limits) (Match, bool) {
	start := windowStart(st.from, len(buf), lim.Window)
	if i := bytes.Index(buf[start:], m.lit); i >= 0 {
		s := start + i
		st.from = s
		return Match{Start: s, End: s + len(m.lit)}, true
	}
	st.from = max(start, len(buf)-len(m.lit)+1)
	return Match{}, false
}

func (m *Matcher) findLine(buf []byte, window int) (Match, bool) {
	base := windowStart(0, len(buf), window)
	end := base + len(bytes.TrimRight(buf[base:], linePadding)) + m.padding
	if end > len(buf) {
		return Match{}, false
	}
	s := end - len(m.lit)
	if m.fold {
		s = base + bytes.LastIndexAny(buf[base:end], "\r\n") + 1
		if !bytes.EqualFold(buf[s:end], m.lit) {
			return Match{}, false
		}
	} else if s < base || !bytes.Equal(buf[s:end], m.lit) {
		return Match{}, false
	}
	if s > 0 && buf[s-1] != '\n' && buf[s-1] != '\r' {
		return Match{}, false
	}
	return Match{Start: s, End: len(buf)}, true
}

func (m *Matcher) findRegexp(buf []byte, st *State, lim Limits) (Match, bool) {
	end := len(buf)
	if !lim.Final {
		end = completeUTF8(buf)
	}
	if !m.required(buf[:end], st, lim.Window) {
		return Match{}, false
	}
	// Incomplete UTF-8 still occupies space in the byte window. Delay
	// searching those bytes without admitting older ones at the front.
	start := min(end, windowStart(st.from, len(buf), lim.Window))
	// A line-local match cannot start on a line before its first
	// required literal. Locate that line only on a prefilter hit, so
	// misses never rescan an unterminated line for every new chunk.
	if m.lineLocal && st.reqFrom > start {
		start += bytes.LastIndexByte(buf[start:st.reqFrom], '\n') + 1
	}
	loc := m.re.FindSubmatchIndex(buf[start:end])
	if loc == nil {
		// A sliding window can put the start of text inside a previously
		// rejected line and change a ^ or word-boundary assertion.
		if m.lineLocal && lim.Window == 0 {
			st.from = start + bytes.LastIndexByte(buf[start:end], '\n') + 1
			st.reqFrom = max(st.reqFrom, st.from)
		}
		return Match{}, false
	}
	st.from = start
	return regexpMatch(loc, start), true
}

func regexpMatch(loc []int, start int) Match {
	for i := range loc {
		if loc[i] >= 0 {
			loc[i] += start
		}
	}
	return Match{Start: loc[0], End: loc[1], Groups: loc}
}

// A regexp that uses ^ or a word boundary must see the real window
// start. FindAll preserves this context and the regexp's Longest mode.
// Keep the remaining matches only until the input changes or is consumed.
type regexpBatch struct {
	start, end int
	limit      int
	matches    [][]int
}

func (m *Matcher) nextRegexp(buf []byte, st *State, lim Limits) (Match, bool) {
	end := len(buf)
	if !lim.Final {
		end = completeUTF8(buf)
	}
	start := min(end, windowStart(0, len(buf), lim.Window))
	b := st.batch
	if b == nil || b.start != start || b.end != end {
		b = &regexpBatch{start: start, end: end, limit: 8}
		st.batch = b
	}
	for {
		for len(b.matches) > 0 {
			loc := b.matches[0]
			if loc[0]+start >= lim.After {
				return regexpMatch(slices.Clone(loc), start), true
			}
			b.matches = b.matches[1:]
		}
		// Most previews stop after one or two hits. Avoid materializing
		// every possible capture before a case limit or handler can stop us.
		if b.limit == 0 {
			return Match{}, false
		}
		b.matches = m.re.FindAllSubmatchIndex(buf[start:end], b.limit)
		if len(b.matches) < b.limit {
			b.limit = 0
		} else {
			b.limit *= 2
		}
	}
}

func (m *Matcher) findAll(buf []byte, st *State, lim Limits) (Match, bool) {
	if len(st.parts) != len(m.parts) {
		st.parts = make([]State, len(m.parts))
	}
	start, end := len(buf), 0
	for i, p := range m.parts {
		pm, ok := p.Find(buf, &st.parts[i], lim)
		if !ok {
			return Match{}, false
		}
		start, end = min(start, pm.Start), max(end, pm.End)
	}
	return Match{Start: start, End: end}, true
}

func windowStart(from, end, window int) int {
	if window > 0 {
		from = max(from, end-window)
	}
	return max(0, min(from, end))
}

// prefixSuffix returns the length of the longest proper prefix of lit that
// ends buf.
func prefixSuffix(buf, lit []byte, fold bool) int {
	for k := min(len(lit)-1, len(buf)); k > 0; k-- {
		tail, head := buf[len(buf)-k:], lit[:k]
		if fold && bytes.EqualFold(tail, head) || !fold && bytes.Equal(tail, head) {
			return k
		}
	}
	return 0
}

// foldedPrefixSuffix handles folds with different UTF-8 widths and a
// possible unfinished rune at the end of buf.
func foldedPrefixSuffix(buf, lit []byte) int {
	end := completeUTF8(buf)
	for start := max(0, len(buf)-utf8.RuneCount(lit)*utf8.UTFMax+1); start <= end; start++ {
		head, want := buf[start:end], lit
		for len(head) > 0 && len(want) > 0 {
			_, n := utf8.DecodeRune(head)
			_, m := utf8.DecodeRune(want)
			if !bytes.EqualFold(head[:n], want[:m]) {
				break
			}
			head, want = head[n:], want[m:]
		}
		if len(head) == 0 && len(want) > 0 && canCompleteFold(buf[end:], want) {
			return len(buf) - start
		}
	}
	return 0
}

func canCompleteFold(partial, want []byte) bool {
	r, _ := utf8.DecodeRune(want)
	if len(partial) == 0 || r == utf8.RuneError {
		return true // an incomplete sequence can also become invalid
	}
	var b [utf8.UTFMax]byte
	for folded := r; ; {
		n := utf8.EncodeRune(b[:], folded)
		if bytes.HasPrefix(b[:n], partial) {
			return true
		}
		folded = unicode.SimpleFold(folded)
		if folded == r {
			return false
		}
	}
}

// completeUTF8 returns the length of buf without a trailing incomplete
// UTF-8 sequence.
func completeUTF8(buf []byte) int {
	n := len(buf)
	for i := n - 1; i >= 0 && n-i <= utf8.UTFMax; i-- {
		if !utf8.RuneStart(buf[i]) {
			continue
		}
		if utf8.FullRune(buf[i:]) {
			return n
		}
		return i
	}
	return n
}
