package expect

import (
	"context"
	"errors"
	"io"
	"time"
)

// A waitControl runs on the waiter goroutine, bounded by the wait's
// context as well as the caller's own cancellation.
type waitControl func(context.Context, *waiter)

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
	pollMiss   bool        // snapshot exhausted, distinct from a handler error
	noWait     bool        // Poll scans one input snapshot without waiting
	echoMiss   bool        // optional echo used up the relative timer
	control    <-chan waitControl
}

// outcome is what one step of the loop produced. The zero value means
// no decision yet. Every match or failure identifies its member.
type outcome struct {
	m   *member
	r   Result
	act Action
	err error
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

// primary attributes wait-wide failures to the first active member. If
// every EOF handler continued, report EOF on the last one that ran.
func (w *waiter) primary() *member {
	for _, m := range w.members {
		if !m.eofHandled {
			return m
		}
	}
	n := len(w.members)
	return w.members[(w.next+n-1)%n]
}

// run waits until a case returns, an error occurs or ctx ends.
func (w *waiter) run(ctx context.Context) (*member, Result, error) {
	defer w.timer.stop()
	defer w.idle.stop()
	defer w.stopSettle()
	pull := true
	pollExpired := false
	for {
		if len(w.members) == 0 {
			return nil, failed("", nil), ErrNoSessions
		}
		m := w.primary()
		if err := ctx.Err(); err != nil {
			return m, m.pending(), m.s.closedErr(err)
		}
		if m.eofHandled {
			if out := w.interrupted(ctx); out.m != nil {
				return out.m, out.r, out.err
			}
			return m, m.pending(), m.s.rxErr
		}
		// Service pending controls between matches, even with input ready
		// for every scan.
		select {
		case f := <-w.control:
			f(ctx, w)
			continue
		default:
		}
		var out outcome
		if w.echoMiss {
			// Only input already seen while waiting for the echo gets
			// this chance. Do not pull another batch or restart the timer.
			w.echoMiss = false
			out = w.step(ctx, false)
		}
		if out.m == nil {
			out = w.readyTimeout(ctx)
		}
		if out.m == nil {
			out = w.step(ctx, pull)
			pull = !w.noWait
		}
		if out.m == nil {
			switch {
			case !w.noWait:
				out = w.await(ctx)
			case pollExpired:
				w.pollMiss = true
				return m, m.pending(), ErrTimeout
			default:
				// A Poll has only one timeout. Its handler may replace
				// rules and continue scanning the same snapshot.
				pollExpired = true
				out = w.timeout(ctx)
			}
		}
		if !w.continueAfter(&out) {
			return out.m, out.r, out.err
		}
	}
}

// await blocks between scans. Only a timeout can decide the wait here.
// After waking for input, cancellation or a control, run checks the
// current membership and context before scanning again.
func (w *waiter) await(ctx context.Context) outcome {
	w.armSettle()
	select {
	case <-w.settleC():
	case <-ctx.Done():
	case <-w.wake:
	case <-w.timer.c():
		return w.timeout(ctx)
	case <-w.idle.c():
		return w.idleTimeout(ctx)
	case f := <-w.control:
		f(ctx, w)
	}
	return outcome{}
}

// continueAfter applies the handler action to the relative timer. A
// wakeup without a match leaves the budget unchanged.
func (w *waiter) continueAfter(out *outcome) bool {
	if out.m == nil {
		return true
	}
	if out.err != nil || out.act == Return {
		return false
	}
	if out.act == Continue {
		w.timer.reset()
	}
	return true
}

// Check the entire group before each round and after a timer fires.
// A ready match on the next member must not hide another member's Close.
func (w *waiter) interrupted(ctx context.Context) outcome {
	if err := ctx.Err(); err != nil {
		m := w.primary()
		return m.failure(m.s.closedErr(err))
	}
	for _, m := range w.members {
		if m.s.closed.Load() {
			return m.failure(ErrClosed)
		}
	}
	return outcome{}
}

// idleTimeout gives already queued input and EOF priority over a concurrent
// idle tick. Keep the timer armed even if a Group removes that member
// before the next scan. Relative timeouts still include handler time.
func (w *waiter) idleTimeout(ctx context.Context) outcome {
	if out := w.interrupted(ctx); out.m != nil {
		return out
	}
	for _, m := range w.members {
		if !m.eofHandled && m.l.held && m.s.in.ready() {
			w.idle.reset()
			return outcome{}
		}
	}
	w.drainQuiet = true
	return w.primary().failure(ErrIdleTimeout)
}

// readyTimeout checks both budgets between handlers, even when buffered
// matches keep us out of await. Repeated Timeout handlers may otherwise
// keep winning the relative timer and starve the idle deadline.
func (w *waiter) readyTimeout(ctx context.Context) outcome {
	select {
	case <-w.idle.c():
		if out := w.idleTimeout(ctx); out.m != nil {
			return out
		}
	default:
	}
	select {
	case <-w.timer.c():
		return w.timeout(ctx)
	default:
		return outcome{}
	}
}

// step pulls input and evaluates every member once, starting with the
// member after the one that last matched.
func (w *waiter) step(ctx context.Context, pull bool) outcome {
	n := len(w.members)
	if n > 1 {
		if out := w.interrupted(ctx); out.m != nil {
			return out
		}
	}
	for k := range n {
		i := (w.next + k) % n
		m := w.members[i]
		if !m.l.held || m.eofHandled {
			continue
		}
		if m.s.closed.Load() {
			return m.failure(ErrClosed)
		}
		if pull && m.l.pull() {
			w.idle.reset()
		}
		if out := w.stepMember(ctx, m); out.m != nil {
			w.next = (i + 1) % n
			return out
		}
	}
	return outcome{}
}

func (w *waiter) stepMember(ctx context.Context, m *member) outcome {
	if e, mt, ok := m.scanText(w.o); ok {
		if w.settled(m, e) {
			m.trace(ctx, e)
			return m.fire(ctx, e, mt)
		}
		// An overfull lease cannot pull more input. Its enforced silence
		// must not confirm a prompt while more bytes may be queued.
		if !m.l.overLimit() {
			m.trace(ctx, nil)
			return outcome{}
		}
	}
	m.settling = nil
	m.trace(ctx, nil)
	s := m.s
	if m.l.overPendingLimit() {
		return m.failure(ErrBufferLimit)
	}
	if w.o.stream != nil && len(s.rx) >= min(streamWindow, m.l.limit()) {
		return w.streamOut(ctx, m)
	}
	if e := m.inputEvent(); e != nil {
		out := m.fireEvent(ctx, e, true)
		if out.err == nil && out.act != Return && e.c.Pattern.kind != patternFullBuffer {
			// Keep the lease until removal or the end of the wait, but
			// let the remaining members handle input and timeouts.
			m.eofHandled = true
		}
		return out
	}
	if m.l.overLimit() {
		return m.failure(ErrBufferLimit)
	}
	if m.l.ended() {
		w.inputEnd = true
		return m.failure(s.closedErr(s.rxErr))
	}
	return outcome{}
}

// scanForwarded runs one raw receiver over its current input. Interact
// has already shown the bytes. Relay forwards each accepted prefix before
// running its handler. Both keep their offsets relative to pending input.
func (w *waiter) scanForwarded(ctx context.Context, offset *int, forward func(context.Context, int, int) error) (bool, error) {
	m := w.members[0]
	for {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		if m.s.closed.Load() {
			return true, ErrClosed
		}
		out := w.readyTimeout(ctx)
		if out.m == nil {
			out = m.forwardStep(ctx, w.o, offset, forward)
			if out.m == nil {
				return false, nil
			}
		}
		if !w.continueAfter(&out) {
			return true, out.err
		}
	}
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

// timeout handles expiry of the relative timer.
func (w *waiter) timeout(ctx context.Context) outcome {
	// A blocking select can pick the relative timer when both are due.
	// Apply the same idle priority as readyTimeout before dispatching a
	// timeout case or allowing optional echo fallback.
	if w.idle.c() != nil && !time.Now().Before(w.idle.deadline) {
		if out := w.idleTimeout(ctx); out.m != nil {
			return out
		}
	} else if out := w.interrupted(ctx); out.m != nil {
		return out
	}
	for _, m := range w.members {
		if m.eofHandled {
			continue
		}
		m.refreshRules()
		if e := m.event(patternTimeout, patternDefault); e != nil {
			w.timer.reset()
			return m.fireEvent(ctx, e, false)
		}
	}
	w.pollMiss = w.noWait
	return w.primary().failure(ErrTimeout)
}

// streamOut hands the older half of the pending window to the streaming
// fallback.
func (w *waiter) streamOut(ctx context.Context, m *member) outcome {
	n := max(1, min(streamWindow, m.l.limit())/2)
	r := failed(m.s.id, nil)
	r.Match, r.Scope, r.Start, r.End = string(m.s.rx[:n]), ScopeStream, 0, n
	m.trim(n)
	act, err := m.invoke(ctx, w.o.stream, r)
	if err != nil {
		return m.failure(err)
	}
	if act == Continue {
		act = ContinueKeepTimer
	}
	return outcome{m: m, r: r, act: act}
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

func (b *budget) inherit(deadline time.Time) {
	if b.t != nil && !deadline.IsZero() {
		b.t.Reset(time.Until(deadline))
		b.deadline = deadline
	}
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
