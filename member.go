package expect

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/gatework/expect/internal/scan"
)

// entry is one case of a wait with its per-wait state.
type entry struct {
	c          Case
	scope      RuleScope
	index      int
	st         scan.State
	hits       int
	limit      int
	previewEnd int // end of previously previewed text still intact
	resume     int // usually previewEnd, earlier if an edit cut through a match
}

// member is one session taking part in a wait: a single Expect has one,
// a Group several.
type member struct {
	guardReplies     bool   // check handler sends against the input at the match
	collect          bool   // record consumed bytes in out (WithOutput)
	group            *Group // current membership bounds a group handler's context
	forwarding       bool   // unmatched input is forwarded before trimming
	skipSessionRules bool   // internal exchanges match only their own cases
	eofHandled       bool   // the EOF handler continued during this wait
	l                *lease
	s                *Session
	cases            []entry // foreground cases selecting this session
	call             []entry // WithRules
	before           []entry
	after            []entry
	rules            *ruleSet // snapshot used to build before and after
	rewrites         uint64   // the session's rewrites when scans last restarted
	lineStart        int      // final line of the prefix rx[:lineScanned]
	lineScanned      int
	// settling is a Settle case waiting for quiet input since version
	// settleAt; it fires at settleDue unless input changes first.
	settling  *entry
	settleAt  uint64
	settleDue time.Time
	remaining int             // bytes left under WithOutputLimit, negative if unbounded
	out       strings.Builder // bytes consumed by matches, in order
	preview   string          // immutable prefix shared across repeated NoConsume results
}

// A group can bind most cases to other sessions. Allocate one contiguous
// slice per member, sized only for the cases that can run on it.
func newEntries(cases []Case, scope RuleScope, s *Session) []entry {
	selected := func(i int) bool {
		sessions := cases[i].Sessions
		return len(sessions) == 0 || slices.Contains(sessions, s)
	}
	n := len(cases)
	if scope == ScopeCase { // rules cannot restrict their sessions
		for i := range cases {
			if !selected(i) {
				n--
			}
		}
	}
	out := make([]entry, 0, n)
	for i := range cases {
		if n != len(cases) && !selected(i) {
			continue
		}
		c := &cases[i]
		out = append(out, entry{c: *c, scope: scope, index: i, limit: c.limit(scope != ScopeCase)})
	}
	return out
}

func newMember(l *lease, cases []Case, o matchOptions) *member {
	l.pendingLimit = o.pendingLimit
	return &member{
		l: l, s: l.s, rewrites: l.s.rewrites,
		cases:        newEntries(cases, ScopeCase, l.s),
		call:         newEntries(o.rules, ScopeCall, l.s),
		guardReplies: o.emptyInput,
		collect:      o.output, remaining: cmp.Or(o.outLimit, -1),
	}
}

// Interact and Relay return no cumulative Result. Keep the output budget
// for their cases, but never retain all the matches of a long-lived stream.
func newStreamMember(l *lease, cases []Case, o matchOptions, forward bool) *member {
	o.output = false
	m := newMember(l, cases, o)
	m.forwarding = forward
	return m
}

// fire consumes a text match and runs its handler.
func (m *member) fire(ctx context.Context, e *entry, mt scan.Match) outcome {
	if err := m.admitText(e, mt); err != nil {
		return m.failure(err)
	}
	return m.fireText(ctx, e, mt)
}

// admitText checks a candidate before it can be consumed or forwarded.
func (m *member) admitText(e *entry, mt scan.Match) error {
	if mt.End == mt.Start {
		return ErrEmptyMatch
	}
	// A whole read may contain both the match and later input. Charge only
	// the raw prefix including controls hidden by terminal filtering.
	if m.l.overPendingLimit() && m.s.pending.SourceLen(mt.End, m.l.raw) > m.l.limit() {
		return ErrBufferLimit
	}
	return m.admit(e)
}

// fireText handles a match already accepted by admitText.
func (m *member) fireText(ctx context.Context, e *entry, mt scan.Match) outcome {
	if e.c.NoConsume {
		r := m.result(e, m.s.rx[:mt.End], mt, "")
		e.previewEnd, e.resume = mt.End, mt.End
		return m.handle(ctx, e, r, mt.End)
	}
	keep := mt.End
	if e.c.Omit {
		keep = mt.Start
	}
	text, err := m.collectOutput(keep)
	if err != nil {
		m.l.consume(mt.End)
		return m.failure(err)
	}
	r := m.result(e, m.s.rx[:mt.End], mt, text)
	m.l.consume(mt.End)
	m.reset()
	return m.handle(ctx, e, r, mt.End)
}

// fireEvent runs an event case, taking the pending input for an EOF or
// FullBuffer match and leaving it alone for a timeout.
func (m *member) fireEvent(ctx context.Context, e *entry, takeAll bool) outcome {
	if err := m.admit(e); err != nil {
		return m.failure(err)
	}
	return m.handleEvent(ctx, e, takeAll)
}

// handleEvent consumes an admitted event after any required forwarding.
func (m *member) handleEvent(ctx context.Context, e *entry, takeAll bool) outcome {
	r := failed(m.s.id, nil)
	r.Name, r.Scope = e.c.Name, e.scope
	r.CaseIndex, r.RuleIndex = e.indices()
	// A timeout observes the clock without consuming input. Preserve
	// previews and the quiet period of a pending Settle candidate.
	if !takeAll {
		return m.handle(ctx, e, r, 0)
	}
	text, err := m.collectOutput(len(m.s.rx))
	if err == nil && (!m.collect || e.c.Handler != nil) {
		text = string(m.s.rx)
	}
	m.l.consumeAll()
	m.reset()
	if err != nil {
		return m.failure(err)
	}
	r.Before = text
	return m.handle(ctx, e, r, len(text))
}

// handle reports a match of n bytes and runs its handler.
func (m *member) handle(ctx context.Context, e *entry, r Result, n int) outcome {
	ev := Event{Op: OpMatch, Case: e.c.Name, Scope: e.scope, CaseIndex: r.CaseIndex, Bytes: n}
	m.s.emit(ctx, ev)
	if e.c.Handler == nil {
		return outcome{m: m, r: r, act: Return}
	}
	act, err := m.invoke(ctx, e.c.Handler, r)
	if err != nil {
		return m.failure(err)
	}
	return outcome{m: m, r: r, act: act}
}

// invoke applies the receiver's callback scope to the selected handler.
func (m *member) invoke(ctx context.Context, handler Handler, r Result) (Action, error) {
	if m.guardReplies {
		// Capture the receive state while this goroutine owns it. A sender
		// waiting for the writer must not touch lease state after return.
		guard := &replyGuard{s: m.s, pending: len(m.s.rx) > 0 || m.l.overLimit(), readErr: m.s.rxErr}
		defer guard.expired.Store(true)
		ctx = context.WithValue(ctx, replyKey{}, guard)
	}
	if m.group != nil {
		return m.group.invoke(ctx, handler, m.s, r)
	}
	if m.l.wrapHandler != nil {
		handler = m.l.wrapHandler(handler)
	}
	act, err := handler(ctx, m.s, r)
	return act, m.s.closedErr(err)
}

// admit counts a match of e and enforces its limit before anything is
// consumed.
func (m *member) admit(e *entry) error {
	e.hits++
	if e.limit != Unlimited && e.hits > e.limit {
		ci, ri := e.indices()
		return &CaseLimitError{Session: m.s.id, Name: e.c.Name, Scope: e.scope, CaseIndex: ci, RuleIndex: ri}
	}
	return nil
}

// groups returns the case groups in priority order.
func (m *member) groups() [4][]entry { return [4][]entry{m.before, m.cases, m.call, m.after} }

// scanText finds the case to fire: the first group with a match wins;
// within it the earliest match, or the first declared with Declaration.
func (m *member) scanText(o matchOptions) (*entry, scan.Match, bool) {
	// A handler may replace the rules while more of this batch is pending.
	m.refreshRules()
	if !m.l.raw && m.rewrites != m.s.rewrites {
		// A paused background wait can miss several rewrites. Only the
		// most recent one describes which text survived.
		if m.rewrites+1 == m.s.rewrites {
			m.restart(0, m.s.unchanged)
		} else {
			m.reset()
		}
	}
	lim := scan.Limits{Final: m.l.ended(), Window: o.window}
	for _, g := range m.groups() {
		var best *entry
		var bm scan.Match
		for i := range g {
			e := &g[i]
			if !e.c.Pattern.isText() {
				continue
			}
			mt, ok := m.findText(e, lim)
			if !ok {
				continue
			}
			if best == nil || mt.Start < bm.Start {
				best, bm = e, mt
			}
			if o.order == Declaration {
				break
			}
		}
		if best != nil {
			return best, bm, true
		}
	}
	return nil, scan.Match{}, false
}

// findText restricts a settling prompt to the current, nonempty line.
func (m *member) findText(e *entry, lim scan.Limits) (scan.Match, bool) {
	if e.c.Settle == 0 {
		return e.find(m.s.rx, lim)
	}
	line := m.lastLineLen()
	if line == 0 {
		return scan.Match{}, false
	}
	lim.Window = min(line, cmp.Or(lim.Window, line))
	mt, ok := e.find(m.s.rx, lim)
	// A regexp may have matched the end of the complete runes while
	// more bytes follow. A raw literal can match those bytes too.
	if ok && mt.End < len(m.s.rx) && !lim.Final && scan.PartialRune(m.s.rx) {
		return scan.Match{}, false
	}
	return mt, ok
}

// After a redraw a match may straddle the edit. Skip only previews
// wholly within the untouched prefix, without saving a hit history.
func (e *entry) find(rx []byte, lim scan.Limits) (scan.Match, bool) {
	for {
		lim.After = e.resume
		mt, ok := e.c.Pattern.m.Find(rx, &e.st, lim)
		if !ok || mt.End > e.previewEnd || mt.End == mt.Start {
			return mt, ok
		}
		e.resume = mt.End
	}
}

// lastLineLen shares the search for the last LF across Settle cases.
// Between restarts the input only grows, even on a long line without LF.
func (m *member) lastLineLen() int {
	rx := m.s.rx
	if i := bytes.LastIndexByte(rx[m.lineScanned:], '\n'); i >= 0 {
		m.lineStart = m.lineScanned + i + 1
	}
	m.lineScanned = len(rx)
	return len(rx) - m.lineStart
}

// hold returns how many pending bytes no text case or rule of any group
// can still match once more input arrives.
func (m *member) hold(window int) int {
	cut := len(m.s.rx)
	for _, g := range m.groups() {
		for i := range g {
			e := &g[i]
			if e.c.Pattern.isText() {
				cut = min(cut, e.c.Pattern.m.Hold(m.s.rx, window))
			}
		}
	}
	return cut
}

// event returns the first case, in priority order, with one of kinds.
func (m *member) event(kinds ...patternKind) *entry {
	for _, g := range m.groups() {
		for i := range g {
			if slices.Contains(kinds, g[i].c.Pattern.kind) {
				return &g[i]
			}
		}
	}
	return nil
}

// inputEvent selects an explicit event case after text matching failed.
// A forwarding receiver can drain a large final batch without a
// FullBuffer case. An ordinary wait must report the limit first.
func (m *member) inputEvent() *entry {
	if m.l.overLimit() {
		if e := m.event(patternFullBuffer); e != nil || !m.forwarding {
			return e
		}
	}
	if m.l.ended() && cleanEOF(m.s.rxErr) {
		return m.event(patternEOF, patternDefault)
	}
	return nil
}

// forwardStep admits a match before forwarding it and runs the handler
// only after successful delivery. Interact has already shown the input.
func (m *member) forwardStep(ctx context.Context, o matchOptions, offset *int, forward func(context.Context, int, int) error) outcome {
	// Consumption precedes the handler. Even when it panics or exits,
	// finalization needs the offset relative to the remaining suffix.
	before := len(m.s.rx)
	defer func() { *offset -= before - len(m.s.rx) }()
	if e, mt, ok := m.scanText(o); ok {
		if err := m.admitText(e, mt); err != nil {
			return m.failure(err)
		}
		if forward != nil {
			if err := forward(ctx, mt.Start, mt.End); err != nil {
				return outcome{m: m, err: err}
			}
		}
		return m.fireText(ctx, e, mt)
	}
	if m.l.overPendingLimit() {
		return m.failure(ErrBufferLimit)
	}
	e := m.inputEvent()
	if e == nil {
		return outcome{}
	}
	if err := m.admit(e); err != nil {
		return m.failure(err)
	}
	// An event has only Before bytes. There is no match to withhold.
	if forward != nil {
		n := len(m.s.rx)
		if err := forward(ctx, n, n); err != nil {
			return outcome{m: m, err: err}
		}
	}
	out := m.handleEvent(ctx, e, true)
	if e.c.Pattern.kind != patternFullBuffer {
		out.act = Return // EOF ends the route even if its handler continues.
	}
	return out
}

// refreshRules switches to the current session rules when they changed.
func (m *member) refreshRules() {
	if m.skipSessionRules {
		return
	}
	rs := m.s.rules.Load()
	if m.rules == rs {
		return
	}
	m.before = newEntries(rs.before, ScopeBefore, m.s)
	m.after = newEntries(rs.after, ScopeAfter, m.s)
	m.rules = rs
}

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

// reset forgets search progress after the buffer was consumed.
func (m *member) reset() { m.restart(0, 0) }

// trim hands a prefix to a stream without revisiting previews retained
// in the suffix.
func (m *member) trim(n int) {
	m.l.consume(n)
	m.restart(n, len(m.s.rx))
}

func (m *member) restart(trimmed, unchanged int) {
	m.rewrites = m.s.rewrites
	m.lineStart, m.lineScanned = 0, 0
	m.settling = nil
	m.preview = ""
	for _, g := range m.groups() {
		for i := range g {
			e := &g[i]
			e.st.Reset()
			if e.previewEnd == 0 {
				continue
			}
			e.previewEnd = min(unchanged, max(0, e.previewEnd-trimmed))
			e.resume = max(0, e.resume-trimmed)
			if e.resume > unchanged {
				e.resume = 0
			}
		}
	}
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

// result shares collected text with the returning result. Give handlers
// independent strings so they cannot inadvertently retain earlier output.
func (m *member) result(e *entry, buf []byte, mt scan.Match, text string) Result {
	r := Result{Session: m.s.id, Name: e.c.Name, Scope: e.scope, Start: mt.Start, End: mt.End}
	r.CaseIndex, r.RuleIndex = e.indices()
	p := e.c.Pattern
	switch {
	case e.previewEnd > 0:
		// Recopying the whole prefix for every preview is quadratic.
		// Appends preserve it until restart invalidates the snapshot.
		if len(m.preview) < mt.Start {
			m.preview = string(m.s.rx)
		}
		r.Before = m.preview[:mt.Start]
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

func (e *entry) indices() (caseIndex, ruleIndex int) {
	if e.scope == ScopeCase {
		return e.index, -1
	}
	return -1, e.index
}
