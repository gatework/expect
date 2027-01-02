package expect

import (
	"context"
	"errors"
	"io"
	"time"
)

// outputWindow bounds peer output kept for output cases.
const outputWindow = 64 << 10

// Interact hands the session to an operator: peer output is copied to
// output (redacted) and operator input is sent to the peer, until the
// escape byte, an input or output case that returns, the end of either
// stream, or ctx ends. It is the receiver for its duration. Interact owns
// input once admitted and closes it on return. input.Close must interrupt
// a blocked Read. output is borrowed. A clean end of either stream returns
// nil if input closes successfully. Input errors are reported even when
// the same Read delivers a returning macro or escape. Close failures
// preserve prior errors. A panic or Goexit in input.Read or input.Close
// is reported as a *CallbackError.
func (s *Session) Interact(ctx context.Context, input io.ReadCloser, output io.Writer, opts ...InteractOption) error {
	o, err := applyInteractOptions(opts)
	if err != nil {
		return err
	}
	if o.cooked {
		return configError("interact option", "cooked callbacks need InteractTerminal")
	}
	if isNil(input) || isNil(output) {
		return configError("interact", "nil input or output")
	}
	l, mo, err := s.admitInteract(ctx, o)
	if err != nil {
		return err
	}
	defer l.release()
	return s.interact(ctx, l, input, output, o, mo)
}

// admitInteract validates matching options and reserves input before an
// interaction touches either terminal.
func (s *Session) admitInteract(ctx context.Context, o interactOptions) (*lease, matchOptions, error) {
	mo, err := s.matchOptions(o.match)
	if err != nil {
		return nil, mo, err
	}
	if !mo.timeoutSet {
		mo.timeout = NoTimeout
	}
	l := &lease{s: s, raw: true}
	if err := l.acquire(ctx, nil); err != nil {
		return nil, mo, err
	}
	return l, mo, nil
}

func (s *Session) interact(ctx context.Context, l *lease, input io.ReadCloser, output io.Writer, o interactOptions, mo matchOptions) error {
	ctx, cancel := s.scoped(ctx)
	defer cancel()
	it := &interaction{
		s: s, l: l, o: o, out: outputWriter{dst: output}, filter: l.outputFilter(),
		member: newStreamMember(l, o.output, mo, o.outputForward),
		local:  newEntries(o.input, ScopeCase, s),
		idle:   newBudget(o.inputTimeout),
	}
	it.waiter = newWaiter(mo, l.wake, it.member)
	if o.echo {
		it.echo = s.newOutputFilter()
	}
	defer it.waiter.timer.stop()
	defer it.waiter.idle.stop()
	defer it.idle.stop()
	start := time.Now()
	err := it.run(ctx, input)
	s.emit(ctx, Event{Op: OpInteract, Duration: time.Since(start), Err: classify(err)})
	return err
}

func joinInteractionError(err error, op string, cause error) error {
	if cause == nil {
		return err
	}
	failure := &streamError{op: "interact: " + op, cause: cause}
	if err == nil {
		return failure
	}
	return errors.Join(err, failure)
}

// interaction is the state of one Interact, owned by its goroutine.
type interaction struct {
	s         *Session
	l         *lease
	o         interactOptions
	out       outputWriter
	filter    *outputFilter
	echo      *outputFilter
	in        *reader
	member    *member // peer matching and handler dispatch for both streams
	local     []entry // input cases
	held      []byte  // operator input held for matching
	inputEOF  bool    // the operator stream reached a clean end
	forwarded int     // rx bytes already shown to the operator
	waiter    *waiter // peer output matching and timers
	idle      budget  // operator idle timer
}

func (it *interaction) run(ctx context.Context, input io.ReadCloser) (err error) {
	it.in = startReader(input)
	defer func() { err = joinInteractionError(err, "close input", it.in.stop()) }()
	err = it.s.closedErr(it.loop(ctx))
	if it.out.err == nil {
		if flushErr := it.flush(); flushErr != nil {
			return errors.Join(err, flushErr)
		}
	}
	return err
}

func (it *interaction) loop(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, err := it.remoteStep(ctx)
		if done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return it.s.closedErr(ctx.Err())
		case <-it.l.wake:
		case c := <-it.in.c:
			if done, err := it.localInput(ctx, c); done || err != nil {
				return err
			}
		case <-it.idle.c():
			if done, err := it.localIdle(ctx); done || err != nil {
				return err
			}
		case <-it.waiter.timer.c():
			if out := it.waiter.timeout(ctx); !it.waiter.continueAfter(&out) {
				return out.err
			}
		case <-it.waiter.idle.c():
			if out := it.waiter.idleTimeout(ctx); out.err != nil {
				return out.err
			}
		}
	}
}

// remoteStep shows new peer output and runs output cases.
func (it *interaction) remoteStep(ctx context.Context) (bool, error) {
	s := it.s
	if it.l.pull() {
		it.waiter.idle.reset()
	}
	if err := it.show(s.rx[it.forwarded:]); err != nil {
		return true, err
	}
	it.forwarded = len(s.rx)
	if done, err := it.waiter.scanForwarded(ctx, &it.forwarded, nil); done {
		return true, err
	}
	if !it.o.outputForward && len(s.rx) > it.l.limit() {
		return true, ErrBufferLimit
	}
	if win := min(outputWindow, it.l.limit()); it.o.outputForward && len(s.rx) > win {
		n := len(s.rx) - win
		it.member.trim(n)
		it.forwarded -= n
	}
	if it.l.ended() {
		if cleanEOF(s.rxErr) {
			return true, nil
		}
		return true, s.closedErr(s.rxErr)
	}
	return false, nil
}

// show writes peer output to the operator through the redaction filter.
func (it *interaction) show(p []byte) error {
	if !it.o.outputForward || len(p) == 0 {
		return nil
	}
	return it.out.write(it.filter.Append(p))
}

// flush emits the redacted tails of both output streams.
func (it *interaction) flush() error {
	if it.o.outputForward {
		if err := it.out.write(it.filter.Finish(nil, cleanEOF(it.s.rxErr))); err != nil {
			return err
		}
	}
	if it.echo != nil {
		// A macro or the peer can end Interact before the rest of the
		// operator's line arrives. Only a clean EOF rules out a suffix.
		return it.out.write(it.echo.Finish(it.held, it.inputEOF))
	}
	return nil
}
