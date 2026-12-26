package scan

import (
	"reflect"
	"regexp"
	"regexp/syntax"
	"strings"
	"sync"
	"unicode/utf8"
)

// Regexp borrows re, including its POSIX or Longest mode. Callers must
// not change re after handing it to the matcher.
func Regexp(re *regexp.Regexp) *Matcher {
	m := &Matcher{kind: kindRegexp}
	m.setRegexp(re)
	if m.leftContext {
		m.resume = sync.OnceValue(func() *regexp.Regexp {
			return borrowedPreview(re)
		})
	}
	return m
}

// LeftmostFirst accepts expressions built by regexp.Compile. Their mode
// is already known, so no equivalence check is needed.
func LeftmostFirst(re *regexp.Regexp) *Matcher {
	m := &Matcher{kind: kindRegexp}
	m.setRegexp(re)
	if m.leftContext {
		m.resume = sync.OnceValue(func() *regexp.Regexp {
			return compilePreview(re.String(), false)
		})
	}
	return m
}

// Regexp.String omits syntax and match mode. Only use a reconstructed
// expression if the entire compiled value matches. No field names or
// internal layout are assumed. Unknown representations use re itself.
func borrowedPreview(re *regexp.Regexp) *regexp.Regexp {
	expr := re.String()
	if plain, err := regexp.Compile(expr); err == nil {
		if reflect.DeepEqual(re, plain) {
			return compilePreview(expr, false)
		}
		plain.Longest()
		if reflect.DeepEqual(re, plain) {
			return compilePreview(expr, true)
		}
	}
	posix, err := regexp.CompilePOSIX(expr)
	if err != nil || !reflect.DeepEqual(re, posix) {
		return nil
	}
	tree, err := syntax.Parse(expr, syntax.POSIX)
	if err != nil {
		return nil
	}
	return compilePreview(tree.String(), true)
}

// A leading dot consumes exactly the rune before a candidate. Every
// candidate shifts left by one rune, preserving both start order and
// longest-match ties. The noncapturing group preserves capture numbers.
func compilePreview(expr string, longest bool) *regexp.Regexp {
	const prefix = `(?s:.)(?:`
	re, err := regexp.Compile(prefix + expr + `)`)
	if err != nil && strings.Contains(expr, `\Q`) {
		// A quoted literal can run to the end of a valid expression.
		// End it explicitly so our closing parenthesis is not quoted.
		re, err = regexp.Compile(prefix + expr + `\E)`)
	}
	if err != nil {
		return nil
	}
	if longest {
		re.Longest()
	}
	return re
}

func (m *Matcher) nextRegexp(buf []byte, lim Limits) (Match, bool) {
	end := len(buf)
	if !lim.Final {
		end = completeUTF8(buf)
	}
	if lim.After >= end {
		return Match{}, false
	}
	start := windowStart(0, len(buf), lim.Window)
	if re := m.resume(); re != nil {
		_, n := utf8.DecodeLastRune(buf[start:lim.After])
		base := lim.After - n
		loc := re.FindSubmatchIndex(buf[base:end])
		if loc == nil {
			return Match{}, false
		}
		_, n = utf8.DecodeRune(buf[base+loc[0] : end])
		loc[0] += n
		return regexpMatch(loc, base), true
	}
	// Fall back at regexp size limits or for an unknown compiled mode.
	for limit := 8; ; limit *= 2 {
		all := m.re.FindAllSubmatchIndex(buf[start:end], limit)
		for _, loc := range all {
			if loc[0]+start >= lim.After {
				return regexpMatch(loc, start), true
			}
		}
		if len(all) < limit {
			return Match{}, false
		}
	}
}
