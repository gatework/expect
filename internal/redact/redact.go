// Package redact masks secrets in a byte stream that arrives in chunks.
//
// A Filter holds back only the bytes that could still begin a secret, so a
// secret split across chunks is masked exactly as if it had arrived whole.
// Line rules mask the submatches of regular expressions (for example the
// cipher text after "password cipher") one complete line at a time.
//
// A Filter is not safe for concurrent use; its owner serializes calls.
package redact

import (
	"bytes"
	"cmp"
	"errors"
	"regexp"
	"slices"
)

// Mask replaces redacted text.
const Mask = "******"

// maxLine bounds the bytes held for a line rule. A line reaching the
// bound is masked through its end instead of being passed to the regexp.
const maxLine = 64 << 10

// ErrEmpty rejects an empty secret.
var ErrEmpty = errors.New("redact: empty secret")

// Filter is a streaming redaction filter. The zero value passes bytes
// through unchanged.
type Filter struct {
	secrets    [][]byte
	rules      []*regexp.Regexp
	mask       []byte
	held       []byte      // original bytes that can still affect a future match
	masked     []span      // established matches in held, including across a release
	masking    bool        // the last emitted byte began or continued a masked run
	lineAt     int         // start of the line still subject to rules, relative to held
	scanned    int         // no LF between lineAt and here
	longLine   bool        // mask the rest of an overlong or partial line
	maskPrefix int         // mask this many more bytes after a trimmed prefix
	projection *projection // visible stream after the first omitted match
}

// New returns a filter that writes replacement (Mask when empty) in place
// of each secret.
func New(replacement string) *Filter {
	if replacement == "" {
		replacement = Mask
	}
	return &Filter{mask: []byte(replacement)}
}

// AddSecrets registers literal secrets for the rest of the stream.
func (f *Filter) AddSecrets(secrets ...string) error {
	if slices.Contains(secrets, "") {
		return ErrEmpty
	}
	for _, s := range secrets {
		if !slices.ContainsFunc(f.secrets, func(b []byte) bool { return string(b) == s }) {
			f.secrets = append(f.secrets, []byte(s))
		}
	}
	return nil
}

// AddRule registers a line rule: in every line re matches, each matched
// submatch is masked, or the whole match when re has no groups.
func (f *Filter) AddRule(re *regexp.Regexp) { f.rules = append(f.rules, re) }

// Clone returns a filter with the same secrets and rules for a new
// stream; held bytes are not copied.
func (f *Filter) Clone() *Filter {
	return &Filter{secrets: slices.Clone(f.secrets), rules: slices.Clone(f.rules), mask: f.mask}
}

// Sync adopts the secrets and rules of src for the rest of the stream,
// keeping the bytes f holds, which the new secrets then also cover.
func (f *Filter) Sync(src *Filter) {
	f.secrets, f.rules, f.mask = slices.Clone(src.secrets), slices.Clone(src.rules), src.mask
}

// MaxSecret returns the length of the longest secret, or zero.
func (f *Filter) MaxSecret() int {
	n := 0
	for _, s := range f.secrets {
		n = max(n, len(s))
	}
	return n
}

// Active reports whether the filter can change any byte.
func (f *Filter) Active() bool { return len(f.secrets) > 0 || len(f.rules) > 0 }

// MaskPartialStart protects a new stream that begins after a discarded
// prefix. The first bytes may be the suffix of a literal secret.
func (f *Filter) MaskPartialStart(partialLine bool) {
	f.maskPrefix = max(0, f.MaxSecret()-1)
	f.longLine = partialLine
}

// Tail previews the end of buf without changing the stream state. It
// masks data whose line context is missing or still arriving.
func (f *Filter) Tail(buf []byte, n int, trimmed, partialLine, final bool) []byte {
	if !f.Active() || len(buf) == 0 {
		return buf[max(0, len(buf)-n):]
	}
	secretOverlap := max(0, f.MaxSecret()-1)
	lookback := secretOverlap
	if len(f.rules) > 0 {
		lookback = max(lookback, maxLine)
	}
	start := max(0, max(0, len(buf)-n)-lookback)
	if start > 0 {
		trimmed, partialLine = true, buf[start-1] != '\n'
	}
	view := Filter{secrets: f.secrets, rules: f.rules, mask: f.mask, held: buf[start:], longLine: partialLine}
	if end := min(len(view.held), secretOverlap); trimmed && end > 0 {
		view.masked = append(view.masked, span{0, end})
	}
	if len(f.rules) > 0 && !final {
		if from := bytes.LastIndexByte(view.held, '\n') + 1; from < len(view.held) {
			view.masked = append(view.masked, span{from, len(view.held)})
		}
	}
	out := view.release(true)
	return out[max(0, len(out)-n):]
}

// Append filters data and returns the bytes that are now safe to release.
func (f *Filter) Append(data []byte) []byte {
	if !f.Active() {
		if len(data) > 0 {
			f.longLine = data[len(data)-1] != '\n'
		}
		return data
	}
	f.retain(data)
	return f.release(false)
}

// Skip processes bytes withheld from the output. They still provide
// context for redacting adjacent data and can complete a retained line.
func (f *Filter) Skip(data []byte) []byte {
	if !f.Active() {
		// A skipped newline does not end an already visible partial line.
		if len(data) > 0 && data[len(data)-1] != '\n' {
			f.longLine = true
		}
		return nil
	}
	// A match may span the session's entire pending buffer.
	out := []byte{}
	for chunk := range slices.Chunk(data, maxLine) {
		if f.projection == nil {
			f.projection = &projection{visible: Filter{masking: f.masking, longLine: f.longLine}}
		}
		f.projection.hide(len(f.held), len(chunk))
		visible := f.Append(chunk)
		if len(out) == 0 {
			out = visible
			continue
		}
		out = append(out, visible...)
	}
	return out
}

// Finish ends the stream: retained bytes are released, and a retained
// secret prefix is masked conservatively.
func (f *Filter) Finish() []byte {
	out := f.release(true)
	f.masking, f.longLine = false, false
	f.maskPrefix = 0
	f.projection = nil
	return out
}

func (f *Filter) retain(data []byte) {
	if n := min(f.maskPrefix, len(data)); n > 0 {
		f.masked = append(f.masked, span{len(f.held), len(f.held) + n})
		f.maskPrefix -= n
	}
	f.held = append(f.held, data...)
}

func (f *Filter) release(final bool) []byte {
	return f.take(f.ready(final), final)
}

// ready classifies complete lines and reports how much of the original
// input can be released. The rest still needs a line ending or lookahead.
func (f *Filter) ready(final bool) int {
	if len(f.rules) > 0 {
		f.scanLines(final)
	}
	cut := len(f.held) - prefixLen(f.held, f.secrets)
	if final {
		if cut < len(f.held) {
			f.masked = append(f.masked, span{cut, len(f.held)})
		}
		cut = len(f.held)
	} else if len(f.rules) > 0 {
		cut = min(cut, f.lineAt)
	}
	return cut
}

// take emits at most the prefix classified by ready. A masked run can
// cross the cut. Its suffix stays marked without emitting a second mask.
func (f *Filter) take(cut int, final bool) []byte {
	if cut == 0 && !final {
		return nil
	}
	// The first rule may be installed mid-line. Only released bytes
	// have lost their context. A retained secret prefix is still here.
	if len(f.rules) == 0 && cut > 0 {
		f.longLine = f.held[cut-1] != '\n'
	}
	f.findSecrets()
	var out []byte
	if f.projection != nil {
		out = f.projection.release(f, cut, final)
	} else {
		out = f.render(cut)
	}
	f.held = f.held[:copy(f.held, f.held[cut:])]
	if len(f.rules) > 0 {
		f.lineAt -= cut
		f.scanned -= cut
	}
	return out
}

// scanLines classifies each complete LF-delimited line once, with its
// original context. It also classifies the final, unterminated line.
func (f *Filter) scanLines(final bool) {
	for f.lineAt < len(f.held) {
		i := bytes.IndexByte(f.held[f.scanned:], '\n')
		end := len(f.held)
		if i >= 0 {
			end = f.scanned + i
		}
		line := f.held[f.lineAt:end]
		if f.longLine || len(line) >= maxLine {
			if len(line) > 0 {
				f.masked = append(f.masked, span{f.lineAt, end})
			}
			f.longLine = i < 0
		} else if i >= 0 || final {
			line = bytes.TrimSuffix(line, []byte{'\r'})
			for _, re := range f.rules {
				f.masked = appendRuleSpans(f.masked, re, line, f.lineAt)
			}
		} else {
			f.scanned = end
			return
		}
		if i >= 0 {
			end++
		}
		f.lineAt, f.scanned = end, end
	}
}

// render masks the decided prefix and rebases any remaining spans.
func (f *Filter) render(cut int) []byte {
	spans := merge(f.masked)
	if len(spans) == 0 {
		f.masking = false
		return slices.Clone(f.held[:cut])
	}
	out := make([]byte, 0, cut)
	f.masked = f.masked[:0]
	at := 0
	for _, s := range spans {
		if s.start < cut {
			if at < s.start {
				out = append(out, f.held[at:s.start]...)
				f.masking = false
			}
			if !f.masking {
				out = append(out, f.mask...)
				f.masking = true
			}
			at = min(s.end, cut)
		}
		if s.end > cut {
			f.masked = append(f.masked, span{max(s.start-cut, 0), s.end - cut})
		}
	}
	if at < cut {
		out = append(out, f.held[at:cut]...)
		f.masking = false
	}
	return out
}

type span struct{ start, end int }

// findSecrets adds literal matches in the original bytes.
func (f *Filter) findSecrets() {
	for _, s := range f.secrets {
		for i := 0; ; {
			j := bytes.Index(f.held[i:], s)
			if j < 0 {
				break
			}
			f.masked = append(f.masked, span{i + j, i + j + len(s)})
			i += j + 1
		}
	}
}

// merge joins adjacent and overlapping spans in place.
func merge(all []span) []span {
	if len(all) < 2 {
		return all
	}
	slices.SortFunc(all, func(a, b span) int { return cmp.Or(cmp.Compare(a.start, b.start), cmp.Compare(a.end, b.end)) })
	merged := all[:1]
	for _, s := range all[1:] {
		last := &merged[len(merged)-1]
		if s.start <= last.end {
			last.end = max(last.end, s.end)
			continue
		}
		merged = append(merged, s)
	}
	return merged
}

func appendRuleSpans(out []span, re *regexp.Regexp, b []byte, offset int) []span {
	for _, loc := range re.FindAllSubmatchIndex(b, -1) {
		if len(loc) == 2 {
			if loc[1] > loc[0] {
				out = append(out, span{offset + loc[0], offset + loc[1]})
			}
			continue
		}
		for g := 2; g+1 < len(loc); g += 2 {
			if loc[g] >= 0 && loc[g+1] > loc[g] {
				out = append(out, span{offset + loc[g], offset + loc[g+1]})
			}
		}
	}
	return out
}

// prefixLen returns the length of the longest suffix of b that is a proper
// prefix of some secret.
func prefixLen(b []byte, secrets [][]byte) int {
	best := 0
	for _, s := range secrets {
		for k := min(len(s)-1, len(b)); k > best; k-- {
			if bytes.Equal(b[len(b)-k:], s[:k]) {
				best = k
				break
			}
		}
	}
	return best
}
