package expect

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"slices"
	"time"

	"golang.org/x/sync/semaphore"
)

// Background is a wait running on its own goroutine, for example to
// answer pagers or watch for asynchronous log messages while the caller
// does something else. Pause hands the input back to foreground receivers
// and Resume takes it again. A Background must not be copied.
type Background struct {
	s      *Session
	ctl    chan waitControl
	resume chan func(context.Context, *lease) bool
	cancel context.CancelFunc
	done   chan struct{}
	pmu    *semaphore.Weighted // serializes Pause and Resume
	paused bool
	r      Result
	err    error
}

// StartBackground takes the receive slot now and runs the wait until a
// case returns, the wait fails, or Stop. Unlike Expect, the relative timer
// defaults to NoTimeout; WithTimeout sets one. A handler panic or Goexit
// ends the wait with a CallbackError.
func (s *Session) StartBackground(ctx context.Context, cases []Case, opts ...MatchOption) (*Background, error) {
	o, err := s.prepare(cases, opts)
	if err != nil {
		return nil, err
	}
	if !o.timeoutSet {
		o.timeout = NoTimeout
	}
	l, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	ctx, cancel := s.scoped(ctx)
	b := &Background{
		s: s, cancel: cancel, done: make(chan struct{}), pmu: semaphore.NewWeighted(1),
		ctl: make(chan waitControl), resume: make(chan func(context.Context, *lease) bool),
	}
	w := newWaiter(o, l.wake, newMember(l, cases, o))
	w.control = b.ctl
	go b.run(ctx, w)
	return b, nil
}

// Pause waits for the running handler to return, freezes the relative,
// idle and Settle timers and releases the input. The parent context
// keeps running. A completed wait returns ErrClosed.
func (b *Background) Pause(ctx context.Context) error {
	if err := b.pmu.Acquire(ctx, 1); err != nil {
		return err
	}
	defer b.pmu.Release(1)
	if b.paused {
		return b.status()
	}
	ack := make(chan struct{})
	pause := func(waitCtx context.Context, w *waiter) {
		w.timer.pause()
		w.idle.pause()
		w.stopSettle()
		m := w.members[0]
		paused := time.Now()
		m.l.release()
		close(ack)
		b.waitResume(waitCtx, w)
		// The next scan restarts the full period if the input changed.
		if m.settling != nil {
			m.settleDue = m.settleDue.Add(time.Since(paused))
		}
	}
	select {
	case b.ctl <- pause:
	case <-b.done:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	<-ack
	b.paused = true
	return nil
}

// Resume takes the input again. It returns ErrBusy while a foreground
// receiver holds it; the Background then stays paused. A completed
// wait returns ErrClosed.
func (b *Background) Resume(ctx context.Context) error {
	if err := b.pmu.Acquire(ctx, 1); err != nil {
		return err
	}
	defer b.pmu.Release(1)
	if !b.paused {
		return b.status()
	}
	reply := make(chan error, 1)
	select {
	case b.resume <- func(waitCtx context.Context, l *lease) bool {
		err := l.acquire(ctx, waitCtx.Done())
		reply <- err
		return err == nil
	}:
	case <-b.done:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := <-reply; err != nil {
		return err
	}
	b.paused = false
	return nil
}

// Stop cancels the wait and waits for it to end, bounded by ctx. A plain
// cancellation is successful. It returns other errors, including a write
// interrupted by Stop.
func (b *Background) Stop(ctx context.Context) error {
	b.cancel()
	select {
	case <-b.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if b.err == context.Canceled { //nolint:errorlint // wrapping may carry a write count or a separate failure
		return nil
	}
	return b.err
}

// Wait returns a detached copy of the background result, or the context
// error if ctx ends first. Multiple callers may wait concurrently.
func (b *Background) Wait(ctx context.Context) (Result, error) {
	select {
	case <-b.done:
		r := b.r
		r.Captures = slices.Clone(r.Captures)
		return r, b.err
	case <-ctx.Done():
		return failed(b.s.id, nil), ctx.Err()
	}
}

// An idempotent control still needs to distinguish a live wait from
// a completed one. Only the waiter closes done.
func (b *Background) status() error {
	select {
	case <-b.done:
		return ErrClosed
	default:
		return nil
	}
}

func (b *Background) run(ctx context.Context, w *waiter) {
	// A completion observer may exit this goroutine while unwinding.
	defer close(b.done)
	defer b.cancel()
	normal := false
	start := time.Now()
	defer func() {
		if v := recover(); v != nil {
			b.err = &CallbackError{Kind: CallbackPanicked}
			// The panic value may hold device output; the stack does not.
			b.s.log.LogAttrs(context.WithoutCancel(ctx), slog.LevelError, "expect: background handler panicked",
				slog.String("stack", string(debug.Stack())))
		} else if !normal {
			b.err = &CallbackError{Kind: CallbackExited}
		}
		m := w.members[0]
		if !normal {
			// The callback unwound w.wait before it could build a result.
			b.r = m.finish(m.pending())
		}
		if m.l.held && b.err != nil && !errors.Is(b.err, context.Canceled) {
			m.waitFailed(ctx, OpBackground, w.o, b.err)
		}
		m.l.release()
		b.s.emitWait(ctx, OpBackground, b.r, start, b.err)
	}()
	_, b.r, b.err = w.wait(ctx)
	normal = true
}

// waitResume blocks a paused waiter until Resume reacquires the input or
// the wait is cancelled.
func (b *Background) waitResume(ctx context.Context, w *waiter) {
	m := w.members[0]
	for {
		select {
		case resume := <-b.resume:
			if !resume(ctx, m.l) {
				continue
			}
			w.timer.resume()
			w.idle.resume()
			return
		case <-ctx.Done():
			return
		}
	}
}
