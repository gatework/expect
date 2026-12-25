package scan

import (
	"strings"
	"unicode/utf8"
)

// Echo matches a command with optional CR, LF or NUL between runes.
// Commands containing those separators or a replacement rune need the
// general regexp matcher to distinguish literal and optional bytes.
func Echo(line string) (*Matcher, bool) {
	if line == "" || strings.ContainsAny(line, "\r\n\x00\uFFFD") {
		return nil, false
	}
	// The KMP failure table lets a partial echo resume across reads
	// without retaining another copy of the peer's input.
	m := &Matcher{kind: kindEcho, lit: []byte(line), fallback: make([]int, len(line))}
	for i := 1; i < len(line); i++ {
		m.fallback[i] = m.advance(m.fallback[i-1], line[i])
	}
	return m, true
}

func (m *Matcher) advance(n int, b byte) int {
	for n > 0 && b != m.lit[n] {
		n = m.fallback[n-1]
	}
	if b == m.lit[n] {
		n++
	}
	return n
}

func echoSeparator(c byte) bool { return c == '\r' || c == '\n' || c == 0 }

// findEcho is used only by Exchange, which searches the entire buffer.
// Wrapping inside a UTF-8 rune invalidates that candidate.
func (m *Matcher) findEcho(buf []byte, st *State) (Match, bool) {
	n := st.echoLen
	for i := st.from; i < len(buf); i++ {
		if echoSeparator(buf[i]) {
			if !utf8.RuneStart(m.lit[n]) {
				n = 0
			}
			continue
		}
		n = m.advance(n, buf[i])
		if n == len(m.lit) {
			// Retrace only the winning span to include the original
			// separators in the offsets, but no preceding whitespace.
			start := i + 1
			for n > 0 {
				start--
				if !echoSeparator(buf[start]) {
					n--
				}
			}
			return Match{Start: start, End: i + 1}, true
		}
	}
	st.from, st.echoLen = len(buf), n
	return Match{}, false
}
