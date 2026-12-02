package expect

import (
	"context"
	"errors"
	"log/slog"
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
// input, which stays buffered. Errors: ErrTimeout, ErrIdleTimeout,
// ErrBufferLimit, ErrClosed, ErrBusy, a CaseLimitError, the context's
// error, the read error (io.EOF at a clean end), or a handler's error.
func (s *Session) Expect(ctx context.Context, cases []Case, opts ...MatchOption) (Result, error) {
	o, err := s.prepare(cases, opts)
	if err != nil {
		return failed(s.id, nil), err
	}
	l, err := s.acquire(ctx, nil)
	if err != nil {
		return failed(s.id, nil), err
	}
	defer l.release()
	ctx, cancel := s.scoped(ctx)
	defer cancel()
	return s.wait(ctx, l, cases, o)
}

// Exchange sends line followed by the line ending, then waits like
// Expect. It takes the input before sending, so a busy session fails with
// ErrBusy without sending anything; the relative timer starts after the
// send. Input that arrived before the call stays pending and is matched
// first, as with Expect.
//
// It always collects Result.Output (see WithOutput): the answered
// confirmations, pagers and the returning case, in order. On failure the
// unconsumed input is in Before.
func (s *Session) Exchange(ctx context.Context, line string, cases []Case, opts ...MatchOption) (result Result, err error) {
	o, err := s.prepare(cases, opts)
	if err != nil {
		return failed(s.id, nil), err
	}
	l, err := s.acquire(ctx, nil)
	if err != nil {
		return failed(s.id, nil), err
	}
	defer l.release()
	ctx, cancel := s.scoped(ctx)
	defer cancel()
	stale := 0
	if o.echo && line != "" {
		stale = l.discard()
	}
	written, sendErr := s.SendLine(ctx, line)
	defer func() {
		result.Written, result.Sent = written, sendErr == nil
	}()
	if sendErr != nil {
		return failed(s.id, s.rx), sendErr
	}
	if o.echo && line != "" {
		start := time.Now()
		n, err := s.awaitEcho(ctx, l, line, o)
		stale += n
		s.emit(ctx, Event{Op: OpEcho, Bytes: stale, Duration: time.Since(start), Err: classify(err)})
		switch {
		case errors.Is(err, errEchoMissed):
			s.log.LogAttrs(ctx, slog.LevelInfo, "expect: no echo, matching without it",
				slog.Duration("waited", time.Since(start).Round(time.Millisecond)), slog.Int("pending", len(s.rx)))
		case err != nil:
			return failed(s.id, s.rx), err
		}
	}
	o.output = true
	return s.wait(ctx, l, cases, o)
}

// wait runs one foreground wait on a held lease.
func (s *Session) wait(ctx context.Context, l *lease, cases []Case, o matchOptions) (Result, error) {
	start := time.Now()
	m := newMember(l, cases, o)
	w := newWaiter(o, l.wake, m)
	_, r, err := w.wait(ctx)
	if err != nil {
		m.waitFailed(ctx, OpExpect, o, err)
	}
	s.emit(ctx, Event{Op: OpExpect, Case: r.Name, Scope: r.Scope, CaseIndex: r.CaseIndex, Duration: time.Since(start), Err: classify(err)})
	return r, err
}

// Poll matches the input that has already arrived without waiting for
// more. Handlers may Continue; Poll then evaluates the remaining input
// once more. Without a match it returns ErrTimeout, or the Timeout or
// Default case.
func (s *Session) Poll(ctx context.Context, cases []Case, opts ...MatchOption) (Result, error) {
	o, err := s.prepare(cases, opts)
	if err != nil {
		return failed(s.id, nil), err
	}
	l, err := s.acquire(ctx, nil)
	if err != nil {
		return failed(s.id, nil), err
	}
	defer l.release()
	ctx, cancel := s.scoped(ctx)
	defer cancel()
	o.timeout, o.idle = 0, 0
	start := time.Now()
	r, err := s.poll(ctx, l, cases, o)
	if err != nil && !errors.Is(err, ErrTimeout) {
		// A Poll without a match is routine; other failures are not.
		newMember(l, cases, o).waitFailed(ctx, OpPoll, o, err)
	}
	s.emit(ctx, Event{Op: OpPoll, Case: r.Name, Scope: r.Scope, CaseIndex: r.CaseIndex, Duration: time.Since(start), Err: classify(err)})
	return r, err
}

func (s *Session) poll(ctx context.Context, l *lease, cases []Case, o matchOptions) (Result, error) {
	m := newMember(l, cases, o)
	w := newWaiter(o, l.wake, m)
	w.noWait = true
	defer w.timer.stop()
	for {
		out := w.step(ctx)
		switch {
		case out.fired || out.ending:
			if out.err != nil || out.act == Return {
				return m.finish(out.r), out.err
			}
		default:
			out = w.timeout(ctx)
			return m.finish(out.r), out.err
		}
	}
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
