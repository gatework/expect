package expect

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"slices"
	"time"

	"github.com/gatework/expect/internal/scan"
)

// entry is one case of a wait with its per-wait state.
type entry struct {
	c     Case
	scope RuleScope
	index int
	st    scan.State
	hits  int
	limit int
	// seen is the NoConsume candidate already observed. Input only grows
	// until it is consumed, so the same offsets mean the same candidate.
	seen   bool
	seenAt scan.Match
}

// member is one session taking part in a wait: a single Expect has one,
// a Group several.
type member struct {
	group            bool
	skipSessionRules bool // internal exchanges match only their own cases
	l                *lease
	s                *Session
	cases            []*entry // foreground cases selecting this session
	call             []*entry // WithRules
	before           []*entry
	after            []*entry
	rulesAt          uint64
	ruled            bool
	rewrites         uint64 // the session's rewrites when scans last restarted
	// settling is a Settle case waiting for quiet input since version
	// settleAt; it fires at settleDue unless input changes first.
	settling  *entry
	settleAt  uint64
	settleDue time.Time
	lazy      *lazyText // the returning result's text still to take from out
	collect   bool      // record consumed bytes in out (WithOutput)
	limit     int       // WithOutputLimit, or zero
	out       []byte    // bytes consumed by matches, in order
}

// waiter runs the matching loop over its members until a case returns or
// the wait fails. All matching state belongs to the goroutine running it.
type waiter struct {
	members    []*member
	cases      []Case // for members joining a Group wait
	o          matchOptions
	wake       chan struct{}
	next       int // round-robin start for fairness across members
	timer      budget
	idle       budget
	settle     *time.Timer // fires at the earliest settleDue of the members
	due        time.Time   // when settle is armed for
	drainQuiet bool        // the idle timer ended the wait
	inputEnd   bool        // an unmatched terminal read error ended the wait
	noWait     bool        // Poll: Settle cases fire at once
	control    chan func(*waiter)
}

// lazyText describes a returning result whose text is taken from the end
// of the collected output instead of being copied: its last tail bytes,
// Before up to split and, with match, Match from split.
type lazyText struct {
	tail, split int
	match       bool
}

// outcome is what one step of the loop produced.
type outcome struct {
	m      *member
	r      Result
	act    Action
	err    error
	fired  bool
	ending bool
}

func newEntries(cases []Case, scope RuleScope, s *Session) []*entry {
	out := make([]*entry, 0, len(cases))
	for i, c := range cases {
		if len(c.Sessions) > 0 && !slices.Contains(c.Sessions, s) {
			continue
		}
		out = append(out, &entry{c: c, scope: scope, index: i, limit: c.limit(scope != ScopeCase)})
	}
	return out
}

func newMember(l *lease, cases []Case, o matchOptions) *member {
	return &member{l: l, s: l.s, rewrites: l.s.rewrites, cases: newEntries(cases, ScopeCase, l.s), call: newEntries(o.rules, ScopeCall, l.s), collect: o.output, limit: o.outLimit}
}

func newWaiter(o matchOptions, wake chan struct{}, members ...*member) *waiter {
	return &waiter{members: members, o: o, wake: wake, timer: newBudget(o.timeout), idle: newBudget(o.idle)}
}

// wait runs the wait and completes the Output of the returning member.
func (w *waiter) wait(ctx context.Context) (*member, Result, error) {
	m, r, err := w.run(ctx)
	if m != nil {
		r = m.finish(r)
	}
	return m, r, err
}

// run waits until a case returns, an error occurs or ctx ends.
func (w *waiter) run(ctx context.Context) (*member, Result, error) {
	defer w.timer.stop()
	defer w.idle.stop()
	defer w.stopSettle()
	for {
		if err := ctx.Err(); err != nil {
			m := w.first()
			return m, m.pending(), m.s.closedErr(err)
		}
		var out outcome
		select {
		case <-w.timer.c():
			out = w.timeout(ctx)
		default:
			out = w.step(ctx)
		}
		if out.fired || out.ending {
			if out.err != nil || out.act == Return {
				return out.m, out.r, out.err
			}
			if out.act == Continue {
				w.timer.reset()
			}
			continue
		}
		w.armSettle()
		select {
		case <-w.settleC():
		case <-ctx.Done():
			continue
		case <-w.wake:
		case <-w.timer.c():
			if out := w.timeout(ctx); out.err != nil || out.act == Return {
				return out.m, out.r, out.err
			}
		case <-w.idle.c():
			w.drainQuiet = true
			m := w.first()
			return m, m.pending(), ErrIdleTimeout
		case f := <-w.control:
			f(w)
		}
	}
}

// step pulls input and evaluates every member once, starting with the
// member after the one that last matched.
func (w *waiter) step(ctx context.Context) outcome {
	n := len(w.members)
	if n == 0 {
		return outcome{err: ErrNoSessions, ending: true}
	}
	for k := range n {
		i := (w.next + k) % n
		m := w.members[i]
		if !m.l.held {
			continue // a paused Background released its input
		}
		m.refreshRules()
		if m.l.pull() {
			w.idle.reset()
		}
		if out := w.stepMember(ctx, m); out.fired || out.ending {
			w.next = (i + 1) % n
			return out
		}
	}
	return outcome{}
}

func (w *waiter) stepMember(ctx context.Context, m *member) outcome {
	if e, mt, ok := m.scanText(w.o); ok {
		if !w.settled(m, e) {
			m.trace(ctx, nil)
			return outcome{}
		}
		m.trace(ctx, e)
		return m.fire(ctx, e, mt)
	}
	m.settling = nil
	m.trace(ctx, nil)
	s := m.s
	if w.o.stream != nil && len(s.rx) >= min(streamWindow, s.o.bufferLimit) {
		return w.streamOut(ctx, m)
	}
	if len(s.rx) > s.o.bufferLimit {
		if e := m.event(patternFullBuffer); e != nil {
			return m.fireEvent(ctx, e, len(s.rx))
		}
		return outcome{m: m, r: m.pending(), err: ErrBufferLimit, ending: true}
	}
	if m.l.ended() {
		return w.end(ctx, m)
	}
	return outcome{}
}

// settled reports whether a match of e may fire now. A Settle case waits
// until its candidate has seen no new input for Settle.
func (w *waiter) settled(m *member, e *entry) bool {
	if e.c.Settle <= 0 || w.noWait || m.l.ended() {
		m.settling = nil
		return true
	}
	if m.settling != e || m.settleAt != m.s.version {
		m.settling, m.settleAt, m.settleDue = e, m.s.version, time.Now().Add(e.c.Settle)
		return false
	}
	if time.Now().Before(m.settleDue) {
		return false
	}
	m.settling = nil
	return true
}

// armSettle points the settle timer at the earliest pending deadline.
func (w *waiter) armSettle() {
	var due time.Time
	for _, m := range w.members {
		if m.settling != nil && (due.IsZero() || m.settleDue.Before(due)) {
			due = m.settleDue
		}
	}
	switch {
	case due.IsZero():
		w.stopSettle()
	case w.settle == nil:
		w.settle, w.due = time.NewTimer(time.Until(due)), due
	case !due.Equal(w.due):
		w.settle.Reset(time.Until(due))
		w.due = due
	}
}

func (w *waiter) settleC() <-chan time.Time {
	if w.settle == nil || w.due.IsZero() {
		return nil
	}
	return w.settle.C
}

func (w *waiter) stopSettle() {
	if w.settle != nil {
		w.settle.Stop()
		w.due = time.Time{}
	}
}

// end handles the end of a member's input once its buffered text could
// not match.
func (w *waiter) end(ctx context.Context, m *member) outcome {
	err := m.s.rxErr
	if cleanEOF(err) {
		if e := m.event(patternEOF, patternDefault); e != nil {
			return m.fireEvent(ctx, e, len(m.s.rx))
		}
	}
	w.inputEnd = true
	return outcome{m: m, r: m.pending(), err: m.s.closedErr(err), ending: true}
}

// timeout handles expiry of the relative timer.
func (w *waiter) timeout(ctx context.Context) outcome {
	for _, m := range w.members {
		if e := m.event(patternTimeout, patternDefault); e != nil {
			w.timer.reset()
			out := m.fireEvent(ctx, e, 0)
			if out.err == nil && out.act == Continue {
				w.timer.reset()
			}
			return out
		}
	}
	m := w.first()
	return outcome{m: m, r: m.pending(), err: ErrTimeout, ending: true}
}

// fire consumes a text match and runs its handler. It needs no waiter:
// Interact and Relay fire matches of their own loops.
func (m *member) fire(ctx context.Context, e *entry, mt scan.Match) outcome {
	if out, ok := m.admit(e); !ok {
		return out
	}
	if mt.End == mt.Start {
		return outcome{m: m, r: m.pending(), err: ErrEmptyMatch, ending: true}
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
	r := m.result(e, mt, lt)
	if e.c.NoConsume {
		e.seen, e.seenAt = true, scan.Match{Start: mt.Start, End: mt.End}
		return m.handle(ctx, e, r, mt.End)
	}
	keep := mt.End
	if e.c.Omit {
		keep = mt.Start
	}
	if out, ok := m.take(mt.End, keep); !ok {
		return out
	}
	m.lazy = lt
	return m.handle(ctx, e, r, mt.End)
}

// fireEvent runs an event case, consuming n pending bytes into Before.
func (m *member) fireEvent(ctx context.Context, e *entry, n int) outcome {
	if out, ok := m.admit(e); !ok {
		return out
	}
	r := failed(m.s.id, nil)
	lazy := m.collect && e.c.Handler == nil
	if !lazy {
		r.Before = string(m.s.rx[:n])
	}
	r.Name, r.Scope = e.c.Name, e.scope
	r.CaseIndex, r.RuleIndex = e.indices()
	if out, ok := m.take(n, n); !ok {
		return out
	}
	if lazy {
		m.lazy = &lazyText{tail: n, split: n}
	}
	return m.handle(ctx, e, r, n)
}

// streamOut hands the older half of the pending window to the streaming
// fallback.
func (w *waiter) streamOut(ctx context.Context, m *member) outcome {
	n := max(1, min(streamWindow, m.s.o.bufferLimit)/2)
	r := m.pending()
	r.Before, r.Match, r.Scope, r.Start, r.End = "", string(m.s.rx[:n]), ScopeStream, 0, n
	m.l.consume(n)
	m.reset()
	act, err := m.invoke(ctx, w.o.stream, r)
	if act == Continue {
		act = ContinueKeepTimer
	}
	return outcome{m: m, r: r, act: act, err: err, fired: true}
}

// handle reports a match of n bytes and runs its handler.
func (m *member) handle(ctx context.Context, e *entry, r Result, n int) outcome {
	m.s.emit(ctx, Event{Op: OpMatch, Case: e.c.Name, Scope: e.scope, CaseIndex: r.CaseIndex, Bytes: n})
	if e.c.Handler == nil {
		return outcome{m: m, r: r, act: Return, fired: true}
	}
	act, err := m.invoke(ctx, e.c.Handler, r)
	return outcome{m: m, r: r, act: act, err: err, fired: true}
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

func (w *waiter) first() *member {
	if len(w.members) == 0 {
		return &member{s: &Session{}}
	}
	return w.members[0]
}

// admit counts a match of e and enforces its limit before anything is
// consumed.
func (m *member) admit(e *entry) (outcome, bool) {
	e.hits++
	if e.limit != Unlimited && e.hits > e.limit {
		ci, ri := e.indices()
		err := &CaseLimitError{Session: m.s.id, Name: e.c.Name, Scope: e.scope, CaseIndex: ci, RuleIndex: ri}
		return outcome{m: m, r: m.pending(), err: err, ending: true}, false
	}
	return outcome{}, true
}

// groups returns the case groups in priority order.
func (m *member) groups() [4][]*entry { return [4][]*entry{m.before, m.cases, m.call, m.after} }

// scanText finds the case to fire: the first group with a match wins;
// within it the earliest match, or the first declared with Declaration.
func (m *member) scanText(o matchOptions) (*entry, scan.Match, bool) {
	if m.rewrites != m.s.rewrites {
		// Consumption or terminal editing moved the pending offsets.
		m.reset()
	}
	lim := scan.Limits{Final: m.l.ended(), Window: o.window}
	for _, g := range m.groups() {
		var best *entry
		var bm scan.Match
		for _, e := range g {
			if !e.c.Pattern.isText() {
				continue
			}
			el := lim
			if e.c.Settle > 0 {
				line := len(m.s.rx) - bytes.LastIndexByte(m.s.rx, '\n') - 1
				if line == 0 {
					continue // a prompt is never an empty line
				}
				el.Window = min(line, cmp.Or(el.Window, line))
			}
			mt, ok := e.c.Pattern.m.Find(m.s.rx, &e.st, el)
			if !ok || e.seen && mt.Start == e.seenAt.Start && mt.End == e.seenAt.End {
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
func (m *member) hold() int {
	cut := len(m.s.rx)
	for _, g := range m.groups() {
		for _, e := range g {
			if e.c.Pattern.isText() {
				cut = min(cut, e.c.Pattern.m.Hold(m.s.rx))
			}
		}
	}
	return cut
}

// event returns the first case, in priority order, with one of kinds.
func (m *member) event(kinds ...patternKind) *entry {
	for _, g := range m.groups() {
		for _, e := range g {
			if slices.Contains(kinds, e.c.Pattern.kind) {
				return e
			}
		}
	}
	return nil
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

// take consumes the first n pending bytes of a match, collecting the
// first keep of them when asked, and forgets search progress. It fails
// the wait when the collected output exceeds its limit.
func (m *member) take(n, keep int) (outcome, bool) {
	if m.collect {
		m.out = append(m.out, m.s.rx[:keep]...)
	}
	m.l.consume(n)
	m.reset()
	if m.limit > 0 && len(m.out) > m.limit {
		return outcome{m: m, r: m.pending(), err: ErrOutputLimit, ending: true}, false
	}
	return outcome{}, true
}

// reset forgets search progress after the buffer was consumed.
func (m *member) reset() {
	m.rewrites = m.s.rewrites
	m.settling = nil
	for _, g := range m.groups() {
		for _, e := range g {
			e.st.Reset()
			e.seen = false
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

func (m *member) pending() Result {
	if m.l == nil || !m.l.held {
		return failed(m.s.id, nil)
	}
	return failed(m.s.id, m.s.rx)
}

// result describes a text match. With lt, Before (and with lt.match also
// Match and captures) are left to output.
func (m *member) result(e *entry, mt scan.Match, lt *lazyText) Result {
	buf := m.s.rx[:mt.End]
	r := Result{Session: m.s.id, Name: e.c.Name, Scope: e.scope, Start: mt.Start, End: mt.End, groups: slices.Clone(mt.Groups)}
	lazyMatch := lt != nil && lt.match
	switch {
	case lazyMatch:
	case lt != nil:
		r.Match = string(buf[mt.Start:])
	default:
		r.Before, r.Match = string(buf[:mt.Start]), string(buf[mt.Start:])
	}
	r.CaseIndex, r.RuleIndex = e.indices()
	names := e.c.Pattern.m.Names()
	for g := 1; 2*g+1 < len(mt.Groups); g++ {
		a, b := mt.Groups[2*g], mt.Groups[2*g+1]
		c := Capture{Start: a, End: b, Matched: a >= 0}
		if g < len(names) {
			c.Name = names[g]
		}
		if c.Matched && !lazyMatch {
			c.Text = string(buf[a:b])
		}
		r.Captures = append(r.Captures, c)
	}
	return r
}

func (e *entry) indices() (caseIndex, ruleIndex int) {
	if e.scope == ScopeCase {
		return e.index, -1
	}
	return -1, e.index
}

// cleanEOF reports whether err is io.EOF, possibly wrapped, and nothing
// else.
func cleanEOF(err error) bool {
	for err != nil {
		if err == io.EOF { //nolint:errorlint // walking the chain by hand to reject joined causes
			return true
		}
		if j, ok := err.(interface{ Unwrap() []error }); ok {
			for _, e := range j.Unwrap() {
				if !cleanEOF(e) {
					return false
				}
			}
			return len(j.Unwrap()) > 0
		}
		err = errors.Unwrap(err)
	}
	return false
}

// budget is a resettable, pausable relative timer; a zero duration never
// fires.
type budget struct {
	d        time.Duration
	t        *time.Timer
	deadline time.Time
	left     time.Duration
	paused   bool
}

func newBudget(d time.Duration) budget {
	b := budget{d: d}
	if d > 0 {
		b.t, b.deadline = time.NewTimer(d), time.Now().Add(d)
	}
	return b
}

func (b *budget) c() <-chan time.Time {
	if b.t == nil || b.paused {
		return nil
	}
	return b.t.C
}

func (b *budget) reset() {
	if b.t != nil && !b.paused {
		b.t.Reset(b.d)
		b.deadline = time.Now().Add(b.d)
	}
}

// pause freezes the remaining time.
func (b *budget) pause() {
	if b.t != nil && !b.paused {
		b.left, b.paused = time.Until(b.deadline), true
		b.t.Stop()
	}
}

// resume restarts the timer with the time left at pause.
func (b *budget) resume() {
	if b.t != nil && b.paused {
		b.paused = false
		b.t.Reset(max(b.left, 0))
		b.deadline = time.Now().Add(b.left)
	}
}

func (b *budget) stop() {
	if b.t != nil {
		b.t.Stop()
	}
}
