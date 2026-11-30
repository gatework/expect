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
// session's write lock is held.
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
// terminal, and records the change in the transcript. It fails with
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
	if err := r.SetSize(rows, cols); err != nil {
		return err
	}
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	return s.tr.Resize(cols, rows)
}

type writeDeadliner interface {
	SetWriteDeadline(t time.Time) error
}

// Send writes text verbatim and returns the bytes the transport accepted.
// Sends are serialized. An error before the write leaves the session
// usable; an error after it closes the session and is a *WriteError.
func (s *Session) Send(ctx context.Context, text string) (int, error) {
	return s.send(ctx, []byte(text), 0, nil)
}

// SendLine writes text followed by the line ending (WithLineEnding).
func (s *Session) SendLine(ctx context.Context, text string) (int, error) {
	return s.send(ctx, []byte(text+s.o.lineEnding), 0, nil)
}

// SendSlow writes text in chunks of chunk bytes, waiting interval before
// each chunk after the first, for devices that drop characters typed
// quickly (console servers, old switches).
func (s *Session) SendSlow(ctx context.Context, text string, chunk int, interval time.Duration) (int, error) {
	if chunk <= 0 || interval < 0 {
		return 0, configError("slow send", "chunk must be positive and interval not negative")
	}
	return s.send(ctx, []byte(text), chunk, func(off int) time.Duration {
		if off > 0 {
			return interval
		}
		return 0
	})
}

// SendPaced writes text byte by byte, waiting pacer(offset) before each.
func (s *Session) SendPaced(ctx context.Context, text string, pacer Pacer) (int, error) {
	if pacer == nil {
		return 0, configError("pacer", "nil")
	}
	return s.send(ctx, []byte(text), 1, pacer)
}

// SendNull writes count NUL bytes (1 to 1024), a keepalive some terminal
// servers need.
func (s *Session) SendNull(ctx context.Context, count int) (int, error) {
	if count < 1 || count > maxNulls {
		return 0, configError("null count", "out of range 1..1024")
	}
	return s.send(ctx, make([]byte, count), 0, nil)
}

// SendBreak asks the transport to send a break of duration d. It fails
// with ErrBreakUnsupported when the transport is not a Breaker.
func (s *Session) SendBreak(ctx context.Context, d time.Duration) error {
	b, ok := s.t.(Breaker)
	if !ok {
		return ErrBreakUnsupported
	}
	if err := s.acquireWriter(ctx); err != nil {
		return err
	}
	defer s.releaseWriter()
	if err := ctx.Err(); err != nil {
		return s.closedErr(err)
	}
	if s.closed.Load() {
		return ErrClosed
	}
	err := b.Break(ctx, d)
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

// send writes p, paced when pacer is set, under the write lock.
func (s *Session) send(ctx context.Context, p []byte, chunk int, pacer Pacer) (int, error) {
	if s.closed.Load() {
		return 0, ErrClosed
	}
	if err := s.acquireWriter(ctx); err != nil {
		return 0, err
	}
	defer s.releaseWriter()
	return s.sendLocked(ctx, p, chunk, pacer)
}

func (s *Session) sendLocked(ctx context.Context, p []byte, chunk int, pacer Pacer) (int, error) {
	if s.closed.Load() {
		return 0, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	wire, err := s.encodeText(p)
	if err != nil {
		return 0, err
	}
	// The transcript keeps the UTF-8 text, so it reads and redacts alike
	// whatever the device charset.
	if err := s.recordSent(p); err != nil {
		s.startClose(err)
		return 0, err
	}
	p = wire
	start := time.Now()
	n, err := s.writeChunks(ctx, p, chunk, pacer)
	s.noteSent(n)
	if _, failed := errors.AsType[*WriteError](err); failed {
		s.startClose(err)
	}
	s.emit(ctx, Event{Op: OpSend, Bytes: n, Duration: time.Since(start), Err: classify(err)})
	if err != nil {
		return n, err
	}
	return n, nil
}

func (s *Session) writeChunks(ctx context.Context, p []byte, chunk int, pacer Pacer) (int, error) {
	if pacer == nil {
		return s.writeAll(ctx, p, 0)
	}
	for off := 0; off < len(p); {
		err := s.waitPace(ctx, pacer(off))
		if err != nil {
			if off > 0 {
				err = &WriteError{Written: off, Cause: err}
			}
			return off, err
		}
		end := off + min(chunk, len(p)-off)
		n, err := s.writeAll(ctx, p[off:end], off)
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
	if s.closed.Load() {
		return ErrClosed
	}
	return ctx.Err()
}

// writeAll writes p to the transport, bounded by ctx and the write
// timeout. A transport with write deadlines is interrupted through them;
// any other transport is closed to interrupt it.
func (s *Session) writeAll(ctx context.Context, p []byte, prior int) (int, error) {
	deadline := s.writeDeadline(ctx)
	dl, ok := s.t.(writeDeadliner)
	if ok {
		if err := dl.SetWriteDeadline(deadline); err != nil {
			if !unsupportedDeadline(err) {
				if prior > 0 {
					return 0, &WriteError{Written: prior, Cause: err}
				}
				return 0, err
			}
			ok = false
		}
	}
	interrupt := func() { _ = s.closeTransport() }
	if ok {
		interrupt = func() { _ = dl.SetWriteDeadline(time.Unix(1, 0)) }
	}
	// Use one interruption source for fallback transports. Joining an
	// already started callback keeps its deadline out of the next write.
	if !ok && !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	var stop func() bool
	var interrupted chan struct{}
	if ctx.Done() != nil {
		interrupted = make(chan struct{})
		stop = context.AfterFunc(ctx, func() { interrupt(); close(interrupted) })
	}
	n, err := s.t.Write(p)
	if stop != nil && !stop() {
		<-interrupted
		if !ok && err == nil {
			err = ctx.Err()
		}
	}
	if err == nil && n < len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		if ctx.Err() != nil {
			err = errors.Join(ctx.Err(), err)
		}
		return n, &WriteError{Written: prior + n, Cause: s.closedErr(err)}
	}
	if ok {
		// Clearing the deadline of a transport the peer already closed is
		// harmless: the write itself completed.
		if err := dl.SetWriteDeadline(time.Time{}); err != nil && !isClosed(err) {
			return n, &WriteError{Written: prior + n, Cause: err}
		}
	}
	return n, nil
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
