package expect

import (
	"context"
	"time"
)

// Expect waits until a case returns.
//
// Cases are matched in groups: the session's Before rules, then cases,
// then WithRules, then the session's After rules. The first group with a
// text match wins; within it the earliest match wins and declaration order
// breaks ties (see WithMatchOrder). A match consumes the input through its
// end, then its handler runs; Continue keeps waiting. A Timeout, Default,
// EOF or FullBuffer case turns the corresponding failure into a match.
//
// On failure the Result has CaseIndex -1 and Before holds the pending
// input, which stays buffered. WithPendingLimit omits oversized input.
// Errors: ErrTimeout, ErrIdleTimeout,
// ErrBufferLimit, ErrClosed, ErrBusy, a CaseLimitError, the context's
// error, the read error (io.EOF at a clean end), or a handler's error.
func (s *Session) Expect(ctx context.Context, cases []Case, opts ...MatchOption) (Result, error) {
	return s.receiveCases(ctx, OpExpect, cases, opts)
}

// Poll matches the pending input and the input already queued when
// scanning starts. Handlers may Continue over this snapshot. Without
// a match it dispatches Timeout or Default at most once. If that handler
// continues and the snapshot still has no match, Poll returns ErrTimeout.
func (s *Session) Poll(ctx context.Context, cases []Case, opts ...MatchOption) (Result, error) {
	return s.receiveCases(ctx, OpPoll, cases, opts)
}

func (s *Session) receiveCases(ctx context.Context, op Operation, cases []Case, opts []MatchOption) (Result, error) {
	o, err := s.prepare(cases, opts)
	if err != nil {
		return failed(s.id, nil), err
	}
	l, err := s.acquire(ctx)
	if err != nil {
		return failed(s.id, nil), err
	}
	defer l.release()
	ctx, cancel := s.scoped(ctx)
	defer cancel()
	return l.wait(ctx, op, cases, o, waitDeadlines{})
}

// Exchange sends line followed by the line ending, then waits like
// Expect. It takes the input before sending, so a busy session fails with
// ErrBusy without sending anything; the relative timer starts after the
// send. Echo synchronization and response matching share that timer
// and the idle deadline. By default earlier input stays pending and is
// matched first.
// WithEcho or WithEchoWait discards it for a nonempty line. WithEmptyInput
// instead refuses the write when input is pending, even with echo enabled.
//
// It always collects Result.Output (see WithOutput): the answered
// confirmations, pagers and the returning case, in order. On failure the
// unconsumed input is in Before unless it exceeded WithPendingLimit.
func (s *Session) Exchange(ctx context.Context, line string, cases []Case, opts ...MatchOption) (result Result, err error) {
	o, err := s.prepare(cases, opts)
	if err != nil {
		return failed(s.id, nil), err
	}
	l, err := s.acquire(ctx)
	if err != nil {
		return failed(s.id, nil), err
	}
	defer l.release()
	ctx, cancel := s.scoped(ctx)
	defer cancel()
	l.pendingLimit = o.pendingLimit
	// A queued writer can still generate replies. Discard only after
	// acquiring the writer and completing all fallible preparation.
	var stale int
	var echo Pattern
	var beforeWrite func() error
	if o.echo && line != "" {
		echo, err = echoPattern(line)
		if err != nil {
			return l.failed(), err
		}
		beforeWrite = func() error { stale = l.discard(); return nil }
	}
	if o.emptyInput {
		beforeWrite = l.checkEmpty
	}
	written, sendErr := s.sendLine(ctx, line, beforeWrite)
	defer func() {
		result.Written, result.Sent = written, sendErr == nil
	}()
	if sendErr != nil {
		return l.failed(), sendErr
	}
	var deadlines waitDeadlines
	if !echo.IsZero() {
		deadlines, err = l.syncEcho(ctx, echo, stale, o)
		if err != nil {
			return l.failed(), err
		}
	}
	o.output = true
	return l.wait(ctx, OpExpect, cases, o, deadlines)
}

// waitDeadlines carries the first deadlines across echo synchronization.
// Subsequent resets still use the full durations from matchOptions.
type waitDeadlines struct {
	timeout, idle time.Time
	echoMiss      bool
}

// wait runs one foreground wait on a held lease. A Poll takes a single
// snapshot, without arming either timer.
func (l *lease) wait(ctx context.Context, op Operation, cases []Case, o matchOptions, deadlines waitDeadlines) (Result, error) {
	start := time.Now()
	if op == OpPoll {
		o.timeout, o.idle = 0, 0
	}
	m := newMember(l, cases, o)
	w := newWaiter(o, l.wake, m)
	w.timer.inherit(deadlines.timeout)
	w.idle.inherit(deadlines.idle)
	w.echoMiss = deadlines.echoMiss
	w.noWait = op == OpPoll
	_, r, err := w.wait(ctx)
	if w.pollMiss {
		l.s.emit(ctx, Event{Op: op, CaseIndex: -1, Duration: time.Since(start), PollMiss: true})
		return r, err
	}
	if err != nil {
		m.waitFailed(ctx, op, o, err)
	}
	l.s.emitWait(ctx, op, r, start, err)
	return r, err
}

// prepare validates cases and options before any receive.
func (s *Session) prepare(cases []Case, opts []MatchOption) (matchOptions, error) {
	o, err := s.matchOptions(opts)
	if err != nil {
		return o, err
	}
	for i, c := range cases {
		if err := c.validate(i, false); err != nil {
			return o, err
		}
	}
	return o, nil
}
