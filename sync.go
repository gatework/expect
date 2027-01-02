package expect

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gatework/expect/internal/scan"
)

// Drain discards input until the peer has been quiet for quiet, the
// equivalent of clearing the buffer before a command in Tcl Expect. It
// returns what it discarded in Before. Session rules still apply, so a
// pager in late output is answered. The relative timer (WithTimeout, or
// the session default) bounds a peer that never goes quiet: Drain then
// fails with ErrTimeout and keeps the input. The end of input also
// completes it, with the read error (io.EOF at a clean end). WithOutput
// includes the discarded tail. If that tail crosses WithOutputLimit,
// Drain consumes it and returns ErrOutputLimit with the collected prefix.
func (s *Session) Drain(ctx context.Context, quiet time.Duration, opts ...MatchOption) (Result, error) {
	if quiet <= 0 {
		return failed(s.id, nil), configError("drain", "quiet must be positive")
	}
	o, err := s.prepare(nil, opts)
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
	start := time.Now()
	o.idle = quiet
	w := newWaiter(o, l.wake, newMember(l, nil, o))
	m, r, err := w.run(ctx)
	if w.drainQuiet || w.inputEnd {
		if w.drainQuiet {
			err = nil
		}
		// The waiter already saved the unconsumed tail in Before.
		_, limitErr := m.collectOutput(len(r.Before))
		l.consumeAll()
		if limitErr != nil {
			r = m.pending()
			err = errors.Join(limitErr, err)
		}
	}
	r = m.finish(r)
	if err != nil {
		m.waitFailed(ctx, OpDrain, o, err)
	}
	s.emit(ctx, Event{Op: OpDrain, Bytes: len(r.Before), Duration: time.Since(start), Err: classify(err)})
	return r, err
}

// WithEmptyInput requires an Exchange to start with no pending input.
// The check runs with both leases at transport admission, after waiting
// for preceding writes. ErrPendingInput preserves the received data
// even if WithEcho was supplied.
//
// The same check applies when a handler uses its callback context to
// send bytes to its own session, including slow, paced and NUL writes
// and SendBreak requests.
// Replies require an empty remainder and no input queued at the first
// write. A callback cannot use that context to send a late answer.
func WithEmptyInput() MatchOption {
	return func(o *matchOptions) error { o.emptyInput = true; return nil }
}

func (l *lease) checkEmpty() error {
	l.pull()
	if len(l.s.rx) > 0 || l.overLimit() {
		return ErrPendingInput
	}
	return l.s.rxErr
}

type replyKey struct{}

// A handler owns its match only until it returns. The inbox, unlike
// the lease, can be inspected safely from a concurrent writer.
type replyGuard struct {
	s       *Session
	pending bool
	readErr error
	expired atomic.Bool
}

func (g *replyGuard) check() error {
	if g.expired.Load() || g.pending || g.s.in.ready() {
		return ErrPendingInput
	}
	return g.readErr
}

func (s *Session) checkReply(ctx context.Context) error {
	guard, _ := ctx.Value(replyKey{}).(*replyGuard)
	if guard == nil || guard.s != s {
		return nil
	}
	return guard.check()
}

// WithEcho makes Exchange synchronize on the echo of its line before
// matching cases: input pending before the send and input that arrives
// before the echo belong to earlier commands (late output, a prompt left
// by a timed-out command, its echo) and are discarded, not matched and not
// collected. The echo itself is not collected either. The echo may contain
// CR, LF or NUL between characters, as devices wrap long lines; enable
// WithTerminalFilter for devices that redraw it with control sequences.
// A device that does not echo fails the Exchange with ErrNoEcho; do not
// use WithEcho for lines a device does not echo, such as passwords.
// When combined with WithEchoWait, the last echo option wins.
func WithEcho() MatchOption {
	return func(o *matchOptions) error {
		o.echo, o.echoWait = true, 0
		return nil
	}
}

// WithEchoWait is WithEcho that waits at most d for the echo and, when it
// does not come, matches the cases without it instead of failing: input
// pending before the send is still discarded, and what arrived since is
// kept. Use it where a device's echo is not known to match, such as a long
// command a device redraws: synchronization then degrades to a delay of d
// instead of a failure at the relative timeout. A clean EOF also lets
// the cases match the final input immediately. OpEcho reports a missed
// echo as ClassTimeout or ClassEOF, with an Info log line. The delay
// counts toward WithTimeout. If it exhausts that timer, the cases get one
// scan of the input already buffered. An idle timeout still fails the wait.
func WithEchoWait(d time.Duration) MatchOption {
	return func(o *matchOptions) error {
		if d <= 0 {
			return configError("echo wait", "must be positive")
		}
		o.echo, o.echoWait = true, d
		return nil
	}
}

// echoPattern matches line as a device echoes it.
func echoPattern(line string) (Pattern, error) {
	if m, ok := scan.Echo(line); ok {
		return Pattern{kind: patternEcho, m: m}, nil
	}
	var b strings.Builder
	for i, r := range line {
		if i > 0 {
			b.WriteString(`[\r\n\x00]*`)
		}
		b.WriteString(regexp.QuoteMeta(string(r)))
	}
	return Compile(b.String())
}

// syncEcho records the entire synchronization stage, including any
// input discarded at write admission. An optional miss keeps the input.
func (l *lease) syncEcho(ctx context.Context, p Pattern, stale int, o matchOptions) (waitDeadlines, error) {
	s := l.s
	start := time.Now()
	var deadlines waitDeadlines
	if o.timeout > 0 {
		deadlines.timeout = start.Add(o.timeout)
	}
	w := l.echoWaiter(p, o)
	_, r, err := w.run(ctx)
	deadlines.idle = w.idle.deadline
	// Only our timer or clean EOF can end an optional echo early. A
	// terminal read error may itself wrap ErrTimeout.
	missed := o.echoWait > 0 && (w.inputEnd && cleanEOF(err) || !w.inputEnd && errors.Is(err, ErrTimeout))
	switch {
	case err == nil:
		stale += len(r.Before)
	case !missed:
		err = fmt.Errorf("%w: %w", ErrNoEcho, err)
	}
	ev := Event{Op: OpEcho, Bytes: stale, Duration: time.Since(start), Err: classify(err)}
	s.emit(ctx, ev)
	if !missed {
		return deadlines, err
	}
	deadlines.echoMiss = !w.inputEnd && o.timeout > 0 && o.echoWait >= o.timeout && len(s.rx) > 0
	s.log.LogAttrs(ctx, slog.LevelInfo, "expect: no echo, matching without it",
		slog.Duration("waited", ev.Duration.Round(time.Millisecond)), slog.Int("pending", len(s.rx)))
	return deadlines, nil
}

// echoWaiter matches only the command echo, without response rules.
func (l *lease) echoWaiter(p Pattern, o matchOptions) *waiter {
	// The response search window can exclude the entire command when
	// the peer returns the echo and response in a single read.
	eo := matchOptions{timeout: o.timeout, idle: o.idle, pendingLimit: o.pendingLimit}
	if o.echoWait > 0 {
		eo.timeout = o.echoWait
		if o.timeout > 0 {
			eo.timeout = min(o.echoWait, o.timeout)
		}
	}
	m := newMember(l, []Case{{Name: "echo", Pattern: p}}, eo)
	m.skipSessionRules = true
	return newWaiter(eo, l.wake, m)
}

// discard drops the input pending on a held lease and returns its size.
func (l *lease) discard() int {
	pending := len(l.s.rx)
	l.consumeAll()
	l.pull()
	n := len(l.s.rx)
	l.consumeAll()
	return pending + n
}
