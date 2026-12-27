package expect

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"time"
)

// maxNulls bounds SendNull.
const maxNulls = 1024

// Pacer returns the delay before the byte at offset; it runs while the
// session's write lock is held. A panic or Goexit after a partial write
// retires the session before unwinding the caller.
type Pacer func(offset int) time.Duration

// Breaker is the optional transport capability behind SendBreak: an SSH
// "break" request (RFC 4335), a Telnet BREAK or a serial line break.
type Breaker interface {
	Break(ctx context.Context, d time.Duration) error
}

// Resizer is the optional transport capability behind Session.Resize: a
// local terminal (spawn), or an SSH channel sending window-change.
type Resizer interface {
	SetSize(rows, cols int) error
}

// Resize tells the peer the window is now cols wide and rows high, so a
// device wraps lines and redraws long commands for the operator's
// terminal. It fails with
// ErrResizeUnsupported when the transport is not a Resizer.
func (s *Session) Resize(rows, cols int) error {
	if rows <= 0 || cols <= 0 {
		return configError("window size", "must be positive")
	}
	r, ok := s.t.(Resizer)
	if !ok {
		return ErrResizeUnsupported
	}
	if s.closed.Load() {
		return ErrClosed
	}
	return s.control("resize", func() error { return r.SetSize(rows, cols) })
}

func (s *Session) control(op string, call func() error) error {
	err := transportCall(call)
	if fault, ok := errors.AsType[*CallbackError](err); ok {
		s.startClose(fault)
		return fault
	}
	return streamFailure(op, err)
}

type writeDeadliner interface {
	SetWriteDeadline(t time.Time) error
}

// Send writes text verbatim and returns the bytes the transport accepted.
// Sends are serialized. An error before the write leaves the session
// usable; an error after it closes the session and is a *WriteError.
func (s *Session) Send(ctx context.Context, text string) (int, error) {
	return s.send(ctx, []byte(text), sendOptions{})
}

// SendLine writes text followed by the line ending (WithLineEnding).
func (s *Session) SendLine(ctx context.Context, text string) (int, error) {
	return s.sendLine(ctx, text, nil)
}

func (s *Session) sendLine(ctx context.Context, text string, beforeWrite func() error) (int, error) {
	return s.send(ctx, []byte(text+s.o.lineEnding), sendOptions{beforeWrite: beforeWrite})
}

// SendSlow writes text in chunks of chunk bytes, waiting interval before
// each chunk after the first, for devices that drop characters typed
// quickly (console servers, old switches).
func (s *Session) SendSlow(ctx context.Context, text string, chunk int, interval time.Duration) (int, error) {
	if chunk <= 0 || interval < 0 {
		return 0, configError("slow send", "chunk must be positive and interval not negative")
	}
	delay := func(off int) time.Duration {
		if off > 0 {
			return interval
		}
		return 0
	}
	return s.send(ctx, []byte(text), sendOptions{chunk: chunk, pacer: delay})
}

// SendPaced writes text byte by byte, waiting pacer(offset) before each.
func (s *Session) SendPaced(ctx context.Context, text string, pacer Pacer) (int, error) {
	if pacer == nil {
		return 0, configError("pacer", "nil")
	}
	return s.send(ctx, []byte(text), sendOptions{chunk: 1, pacer: pacer})
}

// SendNull writes count NUL bytes (1 to 1024), a keepalive some terminal
// servers need.
func (s *Session) SendNull(ctx context.Context, count int) (int, error) {
	if count < 1 || count > maxNulls {
		return 0, configError("null count", "out of range 1..1024")
	}
	return s.send(ctx, make([]byte, count), sendOptions{})
}

// SendBreak asks the transport to send a break of duration d. It fails
// with ErrBreakUnsupported when the transport is not a Breaker.
// Breaks issued by a handler obey the same WithEmptyInput gate as Send.
func (s *Session) SendBreak(ctx context.Context, d time.Duration) error {
	b, ok := s.t.(Breaker)
	if !ok {
		return ErrBreakUnsupported
	}
	if err := s.acquireWriter(ctx); err != nil {
		return err
	}
	defer s.releaseWriter()
	if err := s.writeContextErr(ctx); err != nil {
		return err
	}
	ctx, cancel := s.scoped(ctx)
	defer cancel()
	err := s.closedErr(s.control("send break", func() error {
		// Recheck after the callback goroutine has actually been scheduled.
		if err := s.writeContextErr(ctx); err != nil {
			return err
		}
		if err := s.checkReply(ctx); err != nil {
			return err
		}
		return b.Break(ctx, d)
	}))
	s.emit(ctx, Event{Op: OpBreak, Duration: d, Err: classify(err)})
	return err
}

func (s *Session) acquireWriter(ctx context.Context) error {
	select {
	case s.writing <- struct{}{}:
		return nil
	case <-ctx.Done():
		return s.closedErr(ctx.Err())
	case <-s.done:
		return ErrClosed
	}
}

func (s *Session) releaseWriter() { <-s.writing }

type sendOptions struct {
	chunk       int
	pacer       Pacer
	beforeWrite func() error // unpaced writes only, at transport admission
}

// send serializes the entire operation, including paced writes.
func (s *Session) send(ctx context.Context, p []byte, o sendOptions) (int, error) {
	if s.closed.Load() {
		return 0, ErrClosed
	}
	if err := s.acquireWriter(ctx); err != nil {
		return 0, err
	}
	defer s.releaseWriter()
	return s.sendLocked(ctx, p, o)
}

func (s *Session) sendLocked(ctx context.Context, p []byte, o sendOptions) (int, error) {
	if err := s.writeContextErr(ctx); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil // even a zero-length transport write can block
	}
	wire, err := s.encodeText(p)
	if err != nil {
		return 0, err
	}
	// Tap the original text so both directions use the same charset.
	if err := s.copyToTap(s.txFilter, p); err != nil {
		s.startClose(err)
		return 0, err
	}
	start := time.Now()
	var n int
	if o.pacer == nil {
		n, err = s.writeAll(ctx, wire, 0, o.beforeWrite)
	} else {
		n, err = s.writePaced(ctx, wire, o, start)
	}
	return n, s.finishSend(ctx, start, n, err)
}

func (s *Session) finishSend(ctx context.Context, start time.Time, n int, err error) error {
	s.noteSent(n)
	ev := Event{Op: OpSend, Bytes: n, Duration: time.Since(start)}
	if _, failed := errors.AsType[*WriteError](err); failed {
		reported := make(chan struct{})
		defer close(reported)
		s.closeAfter(err, reported)
	}
	ev.Err = classify(err)
	s.emit(ctx, ev)
	return err
}

func (s *Session) writePaced(ctx context.Context, p []byte, o sendOptions, start time.Time) (int, error) {
	off := 0
	pacing := false
	defer func() {
		// A failed pacer must not leave a partially sent command live.
		// Retire the session, then let the caller observe the original panic or Goexit.
		if !pacing || off == 0 {
			return
		}
		v := recover()
		kind := CallbackExited
		if v != nil {
			kind = CallbackPanicked
		}
		err := &WriteError{Written: off, Cause: &CallbackError{Kind: kind}}
		_ = s.finishSend(ctx, start, off, err)
		if v != nil {
			panic(v)
		}
	}()
	for off < len(p) {
		pacing = true
		delay := o.pacer(off)
		pacing = false
		err := s.waitPace(ctx, delay)
		if err != nil {
			if off > 0 {
				err = &WriteError{Written: off, Cause: err}
			}
			return off, err
		}
		end := off + min(o.chunk, len(p)-off)
		n, err := s.writeAll(ctx, p[off:end], off, nil)
		off += n
		if err != nil {
			return off, err
		}
	}
	return len(p), nil
}

func (s *Session) waitPace(ctx context.Context, d time.Duration) error {
	if d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return s.closedErr(ctx.Err())
		case <-s.done:
			return ErrClosed
		case <-t.C:
		}
	}
	return s.writeContextErr(ctx)
}

// writeAll writes p to the transport, bounded by ctx and the write
// timeout. A transport with write deadlines is interrupted through them;
// any other transport is closed to interrupt it.
func (s *Session) writeAll(ctx context.Context, p []byte, prior int, beforeWrite func() error) (n int, err error) {
	// A transport can unwind from Write or from either deadline call. Only
	// completed writes are evidence, including one followed by a failed reset.
	returned := false
	defer func() {
		if returned {
			return
		}
		cause := transportFault(recover())
		err = &WriteError{Written: prior + n, Cause: cause}
		if cause.Kind == CallbackExited {
			// Goexit cannot return to sendLocked to account for the prefix.
			_ = s.finishSend(ctx, time.Now(), prior+n, err)
		}
	}()
	deadline := s.writeDeadline(ctx)
	dl, _ := s.t.(writeDeadliner)
	if dl != nil {
		if err = dl.SetWriteDeadline(deadline); unsupportedDeadline(err) {
			dl, err = nil, nil
		} else if err != nil {
			if prior > 0 {
				err = &WriteError{Written: prior, Cause: err}
			} else {
				err = streamFailure("set write deadline", err)
			}
		}
	}
	if err == nil {
		n, err = s.writePrepared(ctx, p, prior, beforeWrite, dl, deadline)
		if dl != nil && err == nil {
			// A peer that closed after a successful write is harmless.
			if reset := dl.SetWriteDeadline(time.Time{}); reset != nil && !isClosed(reset) {
				err = &WriteError{Written: prior + n, Cause: reset}
			}
		}
	}
	returned = true
	return n, err
}

func (s *Session) writePrepared(ctx context.Context, p []byte, prior int, beforeWrite func() error, dl writeDeadliner, deadline time.Time) (int, error) {
	if dl == nil && !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	// Encoding, notifying a tap and installing a deadline can take time.
	// Recheck cancellation before admitting this chunk to the transport.
	err := s.writeContextErr(ctx)
	// Check the handler's authority at the first byte of every send.
	// Later chunks may already have an echo queued from this very reply.
	if err == nil && prior == 0 {
		err = s.checkReply(ctx)
	}
	if err == nil && beforeWrite != nil {
		err = beforeWrite()
	}
	if err != nil {
		if dl != nil {
			_ = dl.SetWriteDeadline(time.Time{})
		}
		if prior > 0 {
			return 0, &WriteError{Written: prior, Cause: err}
		}
		return 0, err
	}
	n, err := s.writeTransport(ctx, p, dl)
	if err == nil && n < len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		if ctx.Err() != nil {
			err = errors.Join(ctx.Err(), err)
		}
		return n, &WriteError{Written: prior + n, Cause: s.closedErr(err)}
	}
	return n, nil
}

// Join a cancellation callback even if Write panics or calls Goexit. A
// stale interrupt must never affect a subsequent write or strand the pump.
func (s *Session) writeTransport(ctx context.Context, p []byte, dl writeDeadliner) (n int, err error) {
	if ctx.Done() != nil {
		interrupted := make(chan error, 1)
		stop := context.AfterFunc(ctx, func() {
			s.interruptWrite(dl, interrupted)
		})
		defer func() {
			if !stop() {
				if interruptErr := <-interrupted; interruptErr != nil {
					err = errors.Join(err, interruptErr)
				} else if dl == nil && err == nil {
					err = ctx.Err()
				}
			}
		}()
	}
	n, err = s.t.Write(p)
	if n < 0 || n > len(p) {
		// Only earlier chunks have a trustworthy count.
		n, err = 0, errors.Join(errors.New("expect: invalid write count"), err)
	}
	return n, err
}

// interruptWrite falls back to Close if the transport rejects a new
// deadline. A previous successful SetWriteDeadline does not guarantee
// that the blocked write can still be interrupted through it.
func (s *Session) interruptWrite(dl writeDeadliner, result chan<- error) {
	var err error
	returned := false
	defer func() {
		if !returned {
			err = transportFault(recover())
		}
		if err != nil || dl == nil {
			s.interrupting.Store(true)
			err = errors.Join(err, s.closeTransport())
		}
		result <- err
	}()
	if dl != nil {
		err = dl.SetWriteDeadline(time.Unix(1, 0))
	}
	returned = true
}

func (s *Session) writeContextErr(ctx context.Context) error {
	if s.closed.Load() {
		return ErrClosed
	}
	return ctx.Err()
}

func (s *Session) writeDeadline(ctx context.Context) time.Time {
	deadline := time.Time{}
	if s.o.writeTimeout > 0 {
		deadline = time.Now().Add(s.o.writeTimeout)
	}
	if d, ok := ctx.Deadline(); ok && (deadline.IsZero() || d.Before(deadline)) {
		deadline = d
	}
	return deadline
}

func isClosed(err error) bool {
	return errors.Is(err, os.ErrClosed) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, net.ErrClosed)
}

func unsupportedDeadline(err error) bool {
	return errors.Is(err, os.ErrNoDeadline) || errors.Is(err, errors.ErrUnsupported)
}
