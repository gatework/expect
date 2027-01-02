package expect

import (
	"bytes"
	"context"
	"io"
	"slices"
	"sync"

	"github.com/gatework/expect/internal/scan"
)

// maxHeldInput bounds operator input held back for matching.
const maxHeldInput = 4 << 10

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
	eof := cleanEOF(c.err)
	it.inputEOF = !escaped && eof
	it.held = append(it.held, data...)
	done, err := it.matchLocal(ctx, escaped || c.err != nil)
	// Read may deliver the last macro or escape together with an error.
	// No later receiver can observe a failure on this owned input.
	if c.err != nil && !eof {
		return true, joinInteractionError(err, "read input", c.err)
	}
	if done || err != nil || escaped {
		return true, err
	}
	if eof {
		return it.localEvent(ctx, patternEOF)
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
	m := it.member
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
	r := m.result(e, match, scan.Match{End: len(match), Groups: mt.Groups}, "")
	r.Source = SourceLocal
	if it.o.inputForward {
		if _, err := it.s.Send(ctx, string(match)); err != nil {
			return true, err
		}
	}
	if it.echo != nil {
		if err := it.out.write(it.echo.Append(match)); err != nil {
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
	m := it.member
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
		return it.out.write(it.echo.Skip(p))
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
		n, err := readChunk(rd.r, buf)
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
	err := closeStream(rd.r)
	rd.wg.Wait()
	return err
}
