package expect

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/gatework/expect/internal/scan"
)

const (
	// maxHeldInput bounds operator input held back for matching.
	maxHeldInput = 4 << 10
	// outputWindow bounds peer output kept for output cases.
	outputWindow = 64 << 10
)

// Interact hands the session to an operator: peer output is copied to
// output (redacted) and operator input is sent to the peer, until the
// escape byte, an input or output case that returns, the end of either
// stream, or ctx ends. It is the receiver for its duration. Interact owns
// input once admitted and closes it on return; input.Close must interrupt
// a blocked Read. output is borrowed. A clean end of either stream returns
// nil if input closes successfully. Close failures preserve any prior error.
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
	l, err := s.acquireInput(ctx, nil, true)
	return l, mo, err
}

func (s *Session) interact(ctx context.Context, l *lease, input io.ReadCloser, output io.Writer, o interactOptions, mo matchOptions) error {
	ctx, cancel := s.scoped(ctx)
	defer cancel()
	it := &interaction{
		s: s, l: l, o: o, out: output, filter: l.outputFilter(),
		remote: newStreamMember(l, o.output, mo, o.outputForward), local: newEntries(o.input, ScopeCase, s),
		idle: newBudget(o.inputTimeout),
	}
	it.waiter = newWaiter(mo, l.wake, it.remote)
	if o.echo {
		it.echo = s.newOutputFilter()
	}
	defer it.waiter.timer.stop()
	defer it.waiter.idle.stop()
	defer it.idle.stop()
	start := time.Now()
	err := it.run(ctx, input)
	return s.complete(ctx, Event{Op: OpInteract, Duration: time.Since(start)}, err)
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
	out       io.Writer
	filter    *outputFilter
	echo      *outputFilter
	in        *reader
	remote    *member // output cases over the peer stream
	local     []entry // input cases
	held      []byte  // operator input held for matching
	forwarded int     // rx bytes already shown to the operator
	waiter    *waiter // peer output matching and timers
	idle      budget  // operator idle timer
}

func (it *interaction) run(ctx context.Context, input io.ReadCloser) (err error) {
	it.in = startReader(input)
	defer func() { err = joinInteractionError(err, "close input", it.in.stop()) }()
	if err := it.loop(ctx); err != nil {
		return it.s.closedErr(err)
	}
	return it.flush()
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
	if !it.o.outputForward && len(s.rx) > s.o.bufferLimit {
		return true, ErrBufferLimit
	}
	if win := min(outputWindow, s.o.bufferLimit); it.o.outputForward && len(s.rx) > win {
		n := len(s.rx) - win
		it.remote.trim(n)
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
	return writeOutput(it.out, it.filter.Append(p))
}

// flush emits the redacted tails of both output streams.
func (it *interaction) flush() error {
	if it.o.outputForward {
		if err := writeOutput(it.out, it.filter.Finish(nil, it.l.ended())); err != nil {
			return err
		}
	}
	if it.echo != nil {
		return writeOutput(it.out, it.echo.Finish(it.held, true))
	}
	return nil
}

// localInput handles one chunk of operator input.
func (it *interaction) localInput(ctx context.Context, c chunk) (bool, error) {
	it.idle.reset()
	data := c.data
	escaped := false
	if !it.o.noEscape {
		if i := bytes.IndexByte(data, it.o.escape); i >= 0 {
			data, escaped = data[:i], true
		}
	}
	it.held = append(it.held, data...)
	if done, err := it.matchLocal(ctx, escaped || c.err != nil); done || err != nil {
		return true, err
	}
	switch {
	case escaped:
		return true, nil
	case c.err != nil && cleanEOF(c.err):
		return it.localEvent(ctx, patternEOF)
	case c.err != nil:
		return true, &streamError{op: "interact: read input", cause: c.err}
	}
	return false, nil
}

// localIdle flushes held input and runs an input Timeout case.
func (it *interaction) localIdle(ctx context.Context) (bool, error) {
	// A handler may have kept us busy past the idle deadline while the
	// reader was already offering the rest of a macro.
	select {
	case c := <-it.in.c:
		return it.localInput(ctx, c)
	default:
	}
	defer it.idle.reset()
	if done, err := it.matchLocal(ctx, true); done || err != nil {
		return true, err
	}
	if e := it.localCase(patternTimeout, patternDefault); e == nil {
		return false, nil
	}
	return it.localEvent(ctx, patternTimeout)
}

// matchLocal runs input cases over held input and forwards what can no
// longer match; flush forwards everything left.
func (it *interaction) matchLocal(ctx context.Context, flush bool) (bool, error) {
	for {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		e, mt, ok := it.findLocal(flush)
		if !ok {
			break
		}
		if done, err := it.fireLocal(ctx, e, mt); done || err != nil {
			return true, err
		}
	}
	cut := len(it.held)
	if !flush {
		for i := range it.local {
			e := &it.local[i]
			if e.c.Pattern.isText() {
				cut = min(cut, e.c.Pattern.m.Hold(it.held, 0))
			}
		}
		cut = max(cut, len(it.held)-maxHeldInput)
	}
	err := it.forwardUnmatched(ctx, it.held[:cut])
	it.held = slices.Clone(it.held[cut:])
	return false, err
}

func (it *interaction) findLocal(final bool) (*entry, scan.Match, bool) {
	var best *entry
	var bm scan.Match
	for i := range it.local {
		e := &it.local[i]
		if !e.c.Pattern.isText() {
			continue
		}
		var st scan.State
		if mt, ok := e.c.Pattern.m.Find(it.held, &st, scan.Limits{Final: final}); ok && (best == nil || mt.Start < bm.Start) {
			best, bm = e, mt
		}
	}
	return best, bm, best != nil
}

func (it *interaction) fireLocal(ctx context.Context, e *entry, mt scan.Match) (bool, error) {
	m := &member{s: it.s}
	if err := m.admitText(e, mt); err != nil {
		return true, err
	}
	if err := it.forwardUnmatched(ctx, it.held[:mt.Start]); err != nil {
		return true, err
	}
	match := it.held[mt.Start:mt.End]
	// The prefix has already been forwarded. Local offsets are relative
	// to the matched operator input, including any regexp captures.
	for i, pos := range mt.Groups {
		if pos >= 0 {
			mt.Groups[i] -= mt.Start
		}
	}
	r := m.result(e, match, scan.Match{End: len(match), Groups: mt.Groups}, nil)
	r.Source = SourceLocal
	if it.o.inputForward {
		if _, err := it.s.Send(ctx, string(match)); err != nil {
			return true, err
		}
	}
	if it.echo != nil {
		if err := writeOutput(it.out, it.echo.Append(match)); err != nil {
			return true, err
		}
	}
	it.held = it.held[mt.End:]
	out := m.handle(ctx, e, r, len(r.Match))
	return out.err != nil || out.act == Return, out.err
}

// localEvent runs the input EOF or Timeout case; without one, EOF ends
// the interaction and a timeout is ignored.
func (it *interaction) localEvent(ctx context.Context, kind patternKind) (bool, error) {
	e := it.localCase(kind, patternDefault)
	if e == nil {
		return kind == patternEOF, nil
	}
	m := &member{s: it.s}
	if err := m.admit(e); err != nil {
		return true, err
	}
	r := Result{Session: it.s.id, Source: SourceLocal, Name: e.c.Name, Scope: ScopeCase, CaseIndex: e.index, RuleIndex: -1}
	out := m.handle(ctx, e, r, 0)
	return out.err != nil || out.act == Return || kind == patternEOF, out.err
}

func (it *interaction) localCase(kinds ...patternKind) *entry {
	for i := range it.local {
		if slices.Contains(kinds, it.local[i].c.Pattern.kind) {
			return &it.local[i]
		}
	}
	return nil
}

// forwardUnmatched sends ordinary input without echoing it. Its bytes
// may still complete a secret or a line containing an echoed macro.
func (it *interaction) forwardUnmatched(ctx context.Context, p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if _, err := it.s.Send(ctx, string(p)); err != nil {
		return err
	}
	if it.echo != nil {
		return writeOutput(it.out, it.echo.Skip(p))
	}
	return nil
}

// chunk is one read of operator input; err ends the stream.
type chunk struct {
	data []byte
	err  error
}

// reader owns operator input: one goroutine reads it until an error or
// stop, which closes the input to interrupt the read and joins it.
type reader struct {
	r    io.ReadCloser
	c    chan chunk
	quit chan struct{}
	wg   sync.WaitGroup
}

func startReader(r io.ReadCloser) *reader {
	rd := &reader{r: r, c: make(chan chunk), quit: make(chan struct{})}
	rd.wg.Go(rd.readInput)
	return rd
}

// readInput reports abnormal termination on the same channel as read
// errors. The receiver may already be exiting, in which case stop joins us.
func (rd *reader) readInput() {
	normal := false
	defer func() {
		kind := CallbackExited
		if recover() != nil {
			kind = CallbackPanicked
		} else if normal {
			return
		}
		select {
		case rd.c <- chunk{err: &CallbackError{Kind: kind}}:
		case <-rd.quit:
		}
	}()
	rd.loop()
	normal = true
}

func (rd *reader) loop() {
	buf := make([]byte, 4096)
	for {
		n, err := rd.r.Read(buf)
		c := chunk{data: slices.Clone(buf[:n]), err: err}
		select {
		case rd.c <- c:
		case <-rd.quit:
			return
		}
		if err != nil {
			return
		}
	}
}

func (rd *reader) stop() error {
	close(rd.quit)
	err := rd.r.Close()
	rd.wg.Wait()
	return err
}
