package expect

import (
	"context"
	"sync"
)

// lease is the exclusive right to consume a session's input. Every
// receiver holds one while it runs; the receive state of the session
// (rx, rxErr, version) belongs to the holder.
type lease struct {
	s    *Session
	wake chan struct{}
	// keepaliveDone is set only for a keepalive lease and closed on release.
	keepaliveDone chan struct{}
	discarded     int
	pendingLimit  int // optional per-wait ceiling, owned by the receiver
	held          bool
	draining      bool // discard only input arriving after a keepalive send
	raw           bool // original bytes for Interact and Relay
	// wrapHandler gives InteractTerminal callbacks the operator terminal,
	// including callbacks selected by a session rule.
	wrapHandler func(Handler) Handler
}

// acquire takes the receive slot for a single text receiver.
func (s *Session) acquire(ctx context.Context) (*lease, error) {
	l := &lease{s: s}
	if err := l.acquire(ctx, nil); err != nil {
		return nil, err
	}
	return l, nil
}

// admission is the result of a nonblocking attempt to take input. The
// zero value means success. Only a keepalive can defer the decision.
type admission struct {
	retry <-chan struct{}
	err   error
}

func (l *lease) tryClaim() admission {
	s := l.s
	s.receiveMu.Lock()
	defer s.receiveMu.Unlock()
	switch {
	case s.closed.Load():
		return admission{err: ErrClosed}
	case s.receiver == nil:
		l.claim()
		return admission{}
	case s.receiver.keepaliveDone != nil:
		return admission{retry: s.receiver.keepaliveDone}
	default:
		s.life.busy.Add(1)
		return admission{err: ErrBusy}
	}
}

// acquire waits only for a keepalive lease. A background Resume also
// observes the end of the wait. Group and Relay depend on every session
// they have already acquired.
func (l *lease) acquire(ctx context.Context, waitDone <-chan struct{}, held ...*Session) error {
	var closed <-chan struct{}
	for {
		if err := ctx.Err(); err != nil {
			return l.s.closedErr(err)
		}
		select {
		case <-waitDone:
			return ErrClosed
		case <-closed:
			return ErrClosed
		default:
		}
		a := l.tryClaim()
		if a.retry == nil {
			return a.err
		}
		// Only a blocked acquisition needs to watch earlier sessions.
		if len(held) > 0 && closed == nil {
			done := make(chan struct{})
			closed = done
			notify := sync.OnceFunc(func() { close(done) })
			for _, s := range held {
				stop := s.onClose(notify)
				defer stop()
			}
		}
		select {
		case <-a.retry:
		case <-ctx.Done():
			return l.s.closedErr(ctx.Err())
		case <-waitDone:
			return ErrClosed
		case <-closed:
			return ErrClosed
		case <-l.s.done:
			return ErrClosed
		}
	}
}

// tryKeepaliveLease skips keepalive when another receiver owns the input.
func (s *Session) tryKeepaliveLease() *lease {
	s.receiveMu.Lock()
	defer s.receiveMu.Unlock()
	if s.receiver != nil || s.closed.Load() {
		return nil
	}
	l := &lease{s: s, keepaliveDone: make(chan struct{})}
	l.claim()
	return l
}

// claim installs l as the owner with receiveMu held.
func (l *lease) claim() {
	if l.wake == nil {
		l.wake = make(chan struct{}, 1)
	}
	l.held = true
	l.s.receiver = l
	l.s.rx = l.s.pending.Bytes(l.raw)
	l.s.in.attach(l.wake)
}

// release gives the receive slot back; pending input stays for the next
// receiver. Releasing twice is harmless.
func (l *lease) release() {
	if !l.held {
		return
	}
	l.s.receiveMu.Lock()
	defer l.s.receiveMu.Unlock()
	l.held = false
	l.s.in.attach(nil)
	l.s.receiver = nil
	if l.keepaliveDone != nil {
		close(l.keepaliveDone)
	}
}

// pull moves queued input into the pending buffer, unless it already
// exceeds the buffer limit, and reports whether the buffer grew.
func (l *lease) pull() bool {
	s := l.s
	if l.overLimit() {
		return false
	}
	chunks, n, err := s.in.take()
	if err != nil && s.rxErr == nil {
		s.rxErr = err
	}
	if l.draining {
		l.discarded += n
		return n > 0
	}
	s.pending.Grow(n)
	before := len(s.pending.Bytes(false))
	unchanged := before
	for _, c := range chunks {
		unchanged = min(unchanged, s.pending.Append(c))
	}
	if unchanged < before {
		s.rewrites++
		s.unchanged = unchanged
	}
	if n >= readSize && s.dec == nil {
		s.in.recycle(chunks)
	}
	s.rx = s.pending.Bytes(l.raw)
	if len(chunks) == 0 {
		return false
	}
	s.version++
	return true
}

func (l *lease) limit() int {
	if l.pendingLimit > 0 {
		return min(l.pendingLimit, l.s.o.bufferLimit)
	}
	return l.s.o.bufferLimit
}

// A per-wait limit takes precedence over event cases and forwarding.
// A text match that fits may still consume its prefix from a larger read.
func (l *lease) overPendingLimit() bool {
	return l.pendingLimit > 0 && l.overLimit()
}

// Avoid duplicating an oversized pending buffer on failure. Legacy waits
// without a per-wait ceiling still return a snapshot of the unread input.
func (l *lease) failed() Result {
	if l.overPendingLimit() {
		return failed(l.s.id, nil)
	}
	return failed(l.s.id, l.s.rx)
}

// Draining bypasses pending input. Its limit still applies to the next receiver.
func (l *lease) overLimit() bool {
	return !l.draining && l.s.pending.Len() > l.limit()
}

// consume drops the first n pending bytes from the lease's view.
func (l *lease) consume(n int) {
	l.consumeInput(n, l.raw)
}

// consumeAll also drops control sequences after the last visible byte.
func (l *lease) consumeAll() {
	l.consumeInput(l.s.pending.Len(), true)
}

func (l *lease) consumeInput(n int, raw bool) {
	if n == 0 {
		return
	}
	s := l.s
	last := s.pending.Consume(n, raw)
	s.rxTrimmed, s.rxPartialLine = true, last != '\n'
	s.rx = s.pending.Bytes(l.raw)
	s.version++
	s.rewrites++
	s.unchanged = 0
}

// ended reports whether input ended and nothing is queued any more.
func (l *lease) ended() bool { return l.s.rxErr != nil }

// outputFilter protects a forwarded stream that starts at pending input.
func (l *lease) outputFilter() *outputFilter {
	f := l.s.newOutputFilter()
	if l.s.rxTrimmed {
		f.f.MaskPartialStart(l.s.rxPartialLine)
	}
	return f
}
