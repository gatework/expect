package expect

import (
	"errors"
	"slices"

	"github.com/gatework/expect/internal/redact"
)

// Tap receives redacted bytes from both directions of a session. Received
// sees decoded input before terminal filtering. Sent sees the text offered
// for sending, before transport I/O. Use the send result for delivery counts.
//
// Calls are serialized per session. Methods must return promptly, must not
// call back into the session and must not retain or modify p. A tap error
// retires the session. A best-effort tap can handle its own errors.
type Tap interface {
	Received(p []byte) error
	Sent(p []byte) error
}

// WithTap sends redacted bytes to t. The default is no tap. The caller
// owns t and can release it after Session.Close returns. A partial line
// can delay both directions to preserve the order of the conversation.
func WithTap(t Tap) SessionOption {
	return func(o *sessionOptions) error {
		if isNil(t) {
			return configError("tap", "nil")
		}
		o.tap = t
		return nil
	}
}

type tapState struct {
	stream redact.Duplex
	err    error // sticky so neither direction retries a failed delivery
}

func (s *Session) copyToTap(f *redact.Filter, p []byte) error {
	if s.tap == nil || len(p) == 0 {
		return nil
	}
	s.redactMu.Lock()
	defer s.redactMu.Unlock()
	// A sender may have been encoding text while Close flushed the tap.
	if f == s.txFilter && s.closed.Load() {
		return ErrClosed
	}
	if s.tap.err == nil {
		s.tap.err = s.tap.stream.Append(f, p, s.deliver)
	}
	return s.tap.err
}

// deliver runs under redactMu, including during the final flush. Either
// direction may become ready when a partial line is completed.
func (s *Session) deliver(f *redact.Filter, p []byte) (err error) {
	// The unused capacity can belong to other inbox data.
	p = slices.Clip(p)
	returned := false
	defer func() {
		if returned {
			return
		}
		if recover() != nil {
			err = &CallbackError{Kind: CallbackPanicked}
			return
		}
		// Goexit unwinds the pump or sender without returning an error.
		s.tap.err = &CallbackError{Kind: CallbackExited}
		s.startClose(s.tap.err)
	}()
	if f == s.txFilter {
		err = streamFailure("tap sent", s.o.tap.Sent(p))
	} else {
		err = streamFailure("tap received", s.o.tap.Received(p))
	}
	returned = true
	return err
}

func (s *Session) flushTap() {
	if s.tap == nil {
		return
	}
	s.redactMu.Lock()
	defer s.redactMu.Unlock()
	defer func() {
		if s.tap.err != nil {
			s.closeErr = errors.Join(s.closeErr, s.tap.err)
		}
	}()
	if s.tap.err != nil {
		return
	}
	// A transport fault can truncate a suffix needed by a line rule.
	cause := s.Err()
	if cause != ErrClosed && !cleanEOF(cause) { //nolint:errorlint // a direct Close, never a wrapped transport error
		s.rxFilter.MaskPartialEnd()
	}
	s.tap.err = s.tap.stream.Finish(s.deliver)
}
