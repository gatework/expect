package scan

import (
	"bytes"
	"regexp"
	"regexp/syntax"
	"slices"
	"unicode"
	"unicode/utf8"
)

// setRegexp derives both fast paths from one parse. If the expression
// cannot be analyzed, fall back to searching the full window.
func (m *Matcher) setRegexp(re *regexp.Regexp) {
	m.re = re
	if tree, err := syntax.Parse(re.String(), syntax.Perl); err == nil {
		m.lineLocal = !crossesLines(tree)
		m.leftContext = needsLeftContext(tree)
		m.req, m.reqFold = requiredLiteral(tree)
	} else {
		m.leftContext = true
	}
}

// required reports whether buf may hold a match: without the required
// literal no match exists, so the regexp need not run. It resumes where
// the previous search on the growing buffer stopped.
func (m *Matcher) required(buf []byte, st *State, window int) bool {
	if m.req == nil {
		return true
	}
	from := windowStart(st.reqFrom, len(buf), window)
	var i int
	if m.reqFold {
		i = indexFoldASCII(buf[from:], m.req)
	} else {
		i = bytes.Index(buf[from:], m.req)
	}
	if i < 0 {
		st.reqFrom = max(from, len(buf)-len(m.req)+1)
		return false
	}
	st.reqFrom = from + i
	return true
}

// indexFoldASCII returns the first offset where s equals the lower-case
// ASCII lit ignoring ASCII case, or -1. When lit holds a byte with no
// case (a digit, space or punctuation), candidates are found with the
// vectorized bytes.IndexByte on it.
func indexFoldASCII(s, lit []byte) int {
	k := anchor(lit)
	if k < 0 {
		first := lit[0]
		for i := 0; i+len(lit) <= len(s); i++ {
			if lowerASCII(s[i]) == first && equalFoldASCII(s[i:i+len(lit)], lit) {
				return i
			}
		}
		return -1
	}
	for from := k; from < len(s); {
		j := bytes.IndexByte(s[from:], lit[k])
		if j < 0 {
			return -1
		}
		at := from + j - k // candidate start
		if at+len(lit) > len(s) {
			return -1
		}
		if equalFoldASCII(s[at:at+len(lit)], lit) {
			return at
		}
		from += j + 1
	}
	return -1
}

// anchor returns the index of a byte of lit that has no case, preferring
// one rarer than a space, or -1.
func anchor(lit []byte) int {
	best := -1
	for i, c := range lit {
		if lowerASCII(c) != c || 'a' <= c && c <= 'z' {
			continue
		}
		if c != ' ' {
			return i
		}
		if best < 0 {
			best = i
		}
	}
	return best
}

func equalFoldASCII(a, lower []byte) bool {
	for i, c := range lower {
		if lowerASCII(a[i]) != c {
			return false
		}
	}
	return true
}

func lowerASCII(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}

// requiredLiteral returns the longest literal that every match of re
// contains, found along the top-level concatenation. A case-folded literal
// keeps only runes whose whole fold orbit is ASCII, lower-cased, so a
// byte-wise ASCII comparison is exact. Literal U+FFFD is skipped because
// it also matches invalid UTF-8 input.
func requiredLiteral(t *syntax.Regexp) ([]byte, bool) {
	var best []byte
	var bestFold bool
	consider := func(seg []byte, fold bool) {
		if len(seg) > len(best) {
			best, bestFold = seg, fold
		}
	}
	var walk func(r *syntax.Regexp)
	walk = func(r *syntax.Regexp) {
		switch r.Op { //nolint:exhaustive // only operators whose operand every match contains
		case syntax.OpCapture:
			walk(r.Sub[0])
		case syntax.OpPlus, syntax.OpRepeat:
			// Regexp.String does not identify the original syntax.
			// A Perl lazy repeat (a+? or a{2}?) can instead be an
			// optional repeat in a borrowed POSIX expression.
			if r.Flags&syntax.NonGreedy == 0 && (r.Op == syntax.OpPlus || r.Min >= 1) {
				walk(r.Sub[0])
			}
		case syntax.OpConcat:
			for _, sub := range r.Sub {
				walk(sub)
			}
		case syntax.OpLiteral:
			fold := r.Flags&syntax.FoldCase != 0
			var seg []byte
			for _, c := range r.Rune {
				if ok, lower := literalRune(c, fold); ok {
					seg = utf8.AppendRune(seg, lower)
					continue
				}
				consider(seg, fold)
				seg = nil
			}
			consider(seg, fold)
		}
	}
	walk(t)
	return best, bestFold
}

// literalRune reports whether c can take part in a required literal and
// returns the form to search for.
func literalRune(c rune, fold bool) (bool, rune) {
	if c == utf8.RuneError {
		return false, c
	}
	if !fold {
		return true, c
	}
	for f := unicode.SimpleFold(c); ; f = unicode.SimpleFold(f) {
		if f >= utf8.RuneSelf {
			return false, c
		}
		if f == c {
			break
		}
	}
	if c >= utf8.RuneSelf {
		return false, c
	}
	return true, rune(lowerASCII(byte(c)))
}

// crossesLines reports whether a match could span a newline or rely on
// the start of the entire text, preventing resumption at the last line.
func crossesLines(r *syntax.Regexp) bool {
	switch r.Op { //nolint:exhaustive // only operators that can consume '\n' or anchor at text start matter
	case syntax.OpBeginText, syntax.OpAnyChar:
		return true
	case syntax.OpLiteral:
		if slices.Contains(r.Rune, '\n') {
			return true
		}
	case syntax.OpCharClass:
		for i := 0; i+1 < len(r.Rune); i += 2 {
			if r.Rune[i] <= '\n' && '\n' <= r.Rune[i+1] {
				return true
			}
		}
	}
	return slices.ContainsFunc(r.Sub, crossesLines)
}

// needsLeftContext reports whether starting a new search at the end
// of a preview could change an assertion in re.
func needsLeftContext(re *syntax.Regexp) bool {
	switch re.Op { //nolint:exhaustive // only assertions inspecting the preceding rune
	case syntax.OpBeginText, syntax.OpBeginLine, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return true
	}
	return slices.ContainsFunc(re.Sub, needsLeftContext)
}
