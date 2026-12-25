package expect

import (
	"bytes"
	"cmp"
	"context"
	"slices"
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
	previewEnd int // skip previews already observed by this case
}

// member is one session taking part in a wait: a single Expect has one,
// a Group several.
type member struct {
	ruled            bool
	collect          bool // record consumed bytes in out (WithOutput)
	group            bool
	forwarding       bool // unmatched input is forwarded before trimming
	skipSessionRules bool // internal exchanges match only their own cases
	l                *lease
	s                *Session
	cases            []entry // foreground cases selecting this session
	call             []entry // WithRules
	before           []entry
	after            []entry
	rulesAt          uint64
	rewrites         uint64 // the session's rewrites when scans last restarted
	// settling is a Settle case waiting for quiet input since version
	// settleAt; it fires at settleDue unless input changes first.
	settling  *entry
	settleAt  uint64
	settleDue time.Time
	lazy      *lazyText // the returning result's text still to take from out
	remaining int       // bytes left under WithOutputLimit, negative if unbounded
	out       []byte    // bytes consumed by matches, in order
	preview   string    // immutable prefix shared across repeated NoConsume results
}

// lazyText describes a returning result whose text is taken from the end
// of the collected output instead of being copied: its last tail bytes,
// Before up to split and, with match, Match from split.
type lazyText struct {
	tail, split int
	match       bool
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
	return &member{
		l: l, s: l.s, rewrites: l.s.rewrites,
		cases:   newEntries(cases, ScopeCase, l.s),
		call:    newEntries(o.rules, ScopeCall, l.s),
		collect: o.output, remaining: cmp.Or(o.outLimit, -1),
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
	return m.admit(e)
}

// fireText handles a match already accepted by admitText.
func (m *member) fireText(ctx context.Context, e *entry, mt scan.Match) outcome {
	keep := mt.End
	if e.c.Omit {
		keep = mt.Start
	}
	if !e.c.NoConsume {
		if err := m.limitOutput(mt.End, keep, false); err != nil {
			return m.failure(err)
		}
	}
	// A returning match without handler takes its text from Output, so
	// a large output is copied once; an omitted match is not in Output.
	lazy := m.collect && e.c.Handler == nil && !e.c.NoConsume
	var lt *lazyText
	if lazy {
		lt = &lazyText{tail: mt.Start, split: mt.Start}
		if !e.c.Omit {
			lt.tail, lt.match = mt.End, true
		}
	}
	r := m.result(e, m.s.rx[:mt.End], mt, lt)
	if e.c.NoConsume {
		e.previewEnd = mt.End
		return m.handle(ctx, e, r, mt.End)
	}
	m.take(mt.End, keep, false)
	m.lazy = lt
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
	n := 0
	if takeAll {
		n = len(m.s.rx)
	}
	if err := m.limitOutput(n, n, takeAll); err != nil {
		return m.failure(err)
	}
	r := failed(m.s.id, nil)
	lazy := m.collect && e.c.Handler == nil
	if !lazy {
		r.Before = string(m.s.rx[:n])
	}
	r.Name, r.Scope = e.c.Name, e.scope
	r.CaseIndex, r.RuleIndex = e.indices()
	// A timeout observes the clock without consuming input. Preserve
	// previews and the quiet period of a pending Settle candidate.
	if takeAll {
		m.take(n, n, true)
	}
	if lazy {
		m.lazy = &lazyText{tail: n, split: n}
	}
	return m.handle(ctx, e, r, n)
}

// handle reports a match of n bytes and runs its handler.
func (m *member) handle(ctx context.Context, e *entry, r Result, n int) outcome {
	ev := Event{Op: OpMatch, Case: e.c.Name, Scope: e.scope, CaseIndex: r.CaseIndex, Bytes: n}
	if err := m.s.emit(ctx, ev); err != nil {
		return m.failure(err)
	}
	if e.c.Handler == nil {
		return outcome{m: m, r: r, act: Return}
	}
	act, err := m.invoke(ctx, e.c.Handler, r)
	return outcome{m: m, r: r, act: act, err: err}
}

// invoke bounds a group callback by the lifetime of its matched session.
func (m *member) invoke(ctx context.Context, handler Handler, r Result) (Action, error) {
	if m.group {
		var cancel context.CancelFunc
		ctx, cancel = m.s.scoped(ctx)
		defer cancel()
	}
	return handler(ctx, m.s, r)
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
		// Terminal edits only change text offsets. Raw receivers own
		// their lease throughout and reset on each explicit consume.
		m.reset()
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
			el := lim
			el.After = e.previewEnd
			if e.c.Settle > 0 {
				line := len(m.s.rx) - bytes.LastIndexByte(m.s.rx, '\n') - 1
				if line == 0 {
					continue // a prompt is never an empty line
				}
				el.Window = min(line, cmp.Or(el.Window, line))
			}
			mt, ok := e.c.Pattern.m.Find(m.s.rx, &e.st, el)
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
func (m *member) forwardStep(ctx context.Context, o matchOptions, forward func(context.Context, int, int) error) outcome {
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
	if m.ruled && rs.version == m.rulesAt {
		return
	}
	m.before, m.after = newEntries(rs.before, ScopeBefore, m.s), newEntries(rs.after, ScopeAfter, m.s)
	m.rulesAt, m.ruled = rs.version, true
}

// limitOutput charges the bytes kept by a match independently of output
// collection. A crossing match is consumed without invoking its handler.
func (m *member) limitOutput(n, keep int, takeAll bool) error {
	if m.remaining < 0 {
		return nil
	}
	if keep <= m.remaining {
		m.remaining -= keep
		return nil
	}
	m.take(n, m.remaining, takeAll)
	return ErrOutputLimit
}

// take consumes the first n pending bytes of a match, collecting the
// first keep of them when asked, and forgets search progress.
func (m *member) take(n, keep int, takeAll bool) {
	if m.collect {
		m.out = append(m.out, m.s.rx[:keep]...)
	}
	if takeAll {
		m.l.consumeAll()
	} else {
		m.l.consume(n)
	}
	m.reset()
}

// reset forgets search progress after the buffer was consumed.
func (m *member) reset() { m.restart(0) }

// trim advances past forwarded input without revisiting a preview that
// is still entirely inside the retained suffix.
func (m *member) trim(n int) {
	m.l.consume(n)
	m.restart(n)
}

func (m *member) restart(trimmed int) {
	m.rewrites = m.s.rewrites
	m.settling = nil
	m.preview = ""
	for _, g := range m.groups() {
		for i := range g {
			e := &g[i]
			e.st.Reset()
			if trimmed > 0 {
				e.previewEnd = max(0, e.previewEnd-trimmed)
			} else {
				e.previewEnd = 0
			}
		}
	}
}

// finish completes the Output of a result this member returns.
func (m *member) finish(r Result) Result {
	if m.collect {
		return m.output(r)
	}
	return r
}

// output sets r.Output from the collected bytes and fills a lazy result
// with substrings of it.
func (m *member) output(r Result) Result {
	out := string(m.out)
	r.Output = out
	lt := m.lazy
	m.lazy = nil
	if lt == nil || r.CaseIndex < 0 && r.RuleIndex < 0 {
		return r // not the lazy match: a failure, a handler's result
	}
	buf := out[len(out)-lt.tail:]
	r.Before = buf[:lt.split]
	if lt.match {
		r.Match = buf[lt.split:]
		for i, c := range r.Captures {
			if c.Matched {
				r.Captures[i].Text = buf[c.Start:c.End]
			}
		}
	}
	return r
}

func (m *member) failure(err error) outcome {
	return outcome{m: m, r: m.pending(), err: err}
}

func (m *member) pending() Result {
	if m.l == nil || !m.l.held || m.l.draining {
		return failed(m.s.id, nil)
	}
	return failed(m.s.id, m.s.rx)
}

// result describes a text match. With lt, Before (and with lt.match also
// Match and captures) are left to output.
func (m *member) result(e *entry, buf []byte, mt scan.Match, lt *lazyText) Result {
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
	case lt == nil:
		r.Before = string(buf[:mt.Start])
	}
	lazyMatch := lt != nil && lt.match
	if !lazyMatch {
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
		if c.Matched && !lazyMatch {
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
