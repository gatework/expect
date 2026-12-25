package redact

import (
	"bytes"
	"regexp/syntax"
	"slices"
	"unicode/utf8"
)

// MaskPartialEnd protects the last line when a receiver hands a live
// stream back. A later suffix could complete a rule that does not match
// yet. Keep only text that cannot belong to a capture.
func (f *Filter) MaskPartialEnd() {
	if len(f.rules) == 0 || len(f.held) == 0 {
		return
	}
	start := bytes.LastIndexByte(f.held, '\n') + 1
	line := f.held[start:]
	if len(line) == 0 {
		return
	}
	// Hiding a token can form a new rule prefix in the visible text.
	// A wholly hidden tail contributes nothing to that stream.
	if p := f.projection; p != nil {
		last := len(p.hidden) - 1
		p.partial = last < 0 || p.hidden[last].start > start || p.hidden[last].end < len(f.held)
	}
	safe := len(line)
	for _, rule := range f.rules {
		if rule.NumSubexp() == 0 {
			safe = 0
			break
		}
		tree, err := syntax.Parse(rule.String(), syntax.Perl)
		if err != nil {
			safe = 0
			break
		}
		safe = min(safe, beforeCapture(tree, line))
	}
	if safe < len(line) {
		f.masked = append(f.masked, span{start: start + safe, end: len(f.held)})
	}
}

// beforeCapture recognizes only mandatory literal prefixes outside the
// first capture. A partial prefix at the end of the line is itself safe.
// Unknown shapes, including case folding, protect the entire line.
func beforeCapture(re *syntax.Regexp, line []byte) int {
	switch re.Op { //nolint:exhaustive // unrecognized forms are masked
	case syntax.OpAlternate:
		safe := len(line)
		for _, part := range re.Sub {
			safe = min(safe, beforeCapture(part, line))
		}
		return safe
	case syntax.OpConcat:
		for _, part := range re.Sub {
			if part.Op != syntax.OpBeginText && part.Op != syntax.OpBeginLine {
				return beforeCapture(part, line)
			}
		}
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 || slices.Contains(re.Rune, utf8.RuneError) {
			return 0
		}
		prefix := []byte(string(re.Rune))
		if i := bytes.Index(line, prefix); i >= 0 {
			return i + len(prefix)
		}
		return len(line)
	}
	return 0
}
