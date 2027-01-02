package expect

import "github.com/gatework/expect/internal/scan"

// collectOutput charges a match against the output budget and returns
// just the newly collected text. Callers consume the match even on error.
func (m *member) collectOutput(keep int) (string, error) {
	var err error
	if m.remaining >= 0 {
		if keep > m.remaining {
			keep, err = m.remaining, ErrOutputLimit
		}
		m.remaining -= keep
	}
	if !m.collect || keep == 0 {
		return "", err
	}
	start := m.out.Len()
	m.out.Write(m.s.rx[:keep])
	return m.out.String()[start:], err
}

// finish completes the Output of a result this member returns.
func (m *member) finish(r Result) Result {
	r.Output = m.out.String()
	return r
}

func (m *member) failure(err error) outcome {
	return outcome{m: m, r: m.pending(), err: err}
}

func (m *member) pending() Result {
	if !m.l.held || m.l.draining {
		return failed(m.s.id, nil)
	}
	return m.l.failed()
}

// previewBefore shares a snapshot across successive NoConsume matches.
// Appending only the new suffix avoids quadratic copying across reads.
// Only admitted matches use the snapshot, so it need not include input
// beyond the limit. A restart discards the builder without changing any
// strings already handed to callbacks.
func (m *member) previewBefore(end int) string {
	if m.preview.Len() < end {
		prefix := m.s.rx
		if m.l.pendingLimit > 0 {
			prefix = prefix[:min(len(prefix), m.l.limit())]
		}
		m.preview.Write(prefix[m.preview.Len():])
	}
	return m.preview.String()[:end]
}

// result shares collected text with the returning result. Give handlers
// independent strings so they cannot inadvertently retain earlier output.
func (m *member) result(e *entry, buf []byte, mt scan.Match, text string) Result {
	r := Result{Session: m.s.id, Name: e.c.Name, Scope: e.scope, Start: mt.Start, End: mt.End}
	r.CaseIndex, r.RuleIndex = e.indices()
	p := e.c.Pattern
	switch {
	case e.previewEnd > 0:
		r.Before = m.previewBefore(mt.Start)
	case text != "" && e.c.Handler == nil:
		r.Before, r.Match = text[:mt.Start], text[mt.Start:]
	default:
		r.Before = string(buf[:mt.Start])
	}
	if r.Match == "" {
		// An exact literal already owns an immutable copy of the match.
		// A folded match must retain the peer's spelling.
		if p.kind == patternLiteral && !p.fold {
			r.Match = p.text
		} else {
			r.Match = string(buf[mt.Start:])
		}
	}
	if len(mt.Groups) <= 2 {
		return r
	}
	names := p.m.Names()
	r.Captures = make([]Capture, len(mt.Groups)/2-1)
	for i := range r.Captures {
		g := i + 1
		a, b := mt.Groups[2*g], mt.Groups[2*g+1]
		c := Capture{Start: a, End: b, Matched: a >= 0}
		if g < len(names) {
			c.Name = names[g]
		}
		if c.Matched {
			c.Text = r.Match[a-mt.Start : b-mt.Start]
		}
		r.Captures[i] = c
	}
	return r
}
