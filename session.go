package expect

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"regexp"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/text/encoding"

	"github.com/gatework/expect/internal/redact"
	"github.com/gatework/expect/internal/vt"
)

// Mask replaces a redacted secret in taps and interactive output.
const Mask = redact.Mask

// Session is a conversation with one peer over a byte stream it owns.
//
// One receiver at a time (Expect, Poll, Interact, Background, Group,
// Relay) consumes input; a second gets ErrBusy. Sends are serialized and
// may run concurrently with the receiver. Close may be called at any time
// and from any goroutine. A Session must not be copied.
type Session struct {
	id  string
	t   io.ReadWriteCloser
	o   sessionOptions
	log *slog.Logger
	in  *inbox

	receiveMu sync.Mutex // guards receiver
	receiver  *lease

	// Receive state, owned by the current receiver.
	pending       vt.Buffer
	rx            []byte // active view of pending input
	rxErr         error  // terminal read error, once seen by a receiver
	rxTrimmed     bool   // a prefix of the stream is no longer pending
	rxPartialLine bool   // that prefix did not end at LF
	version       uint64 // changes whenever rx changes
	rewrites      uint64 // counts consumption and erasures of pending bytes; scans restart
	unchanged     int    // text prefix left untouched by the latest rewrite

	rules atomic.Pointer[ruleSet]

	writing      chan struct{}     // serializes writes and guards enc
	interrupting atomic.Bool       // a canceled writer is closing the transport
	enc          *encoding.Encoder // WithCharset encoder, or nil
	dec          *streamDecoder    // WithCharset decoder, owned by the read pump

	redactMu sync.Mutex // guards redaction state and serializes tap calls
	rxFilter *redact.Filter
	txFilter *redact.Filter
	tap      *tapState // nil unless WithTap was set
	// redactGen changes whenever secrets or rules are added, so copies of
	// rxFilter held by Interact and Relay can catch up. Zero means no
	// redaction has been configured.
	redactGen atomic.Uint64

	// scope ends when the session closes; it bounds handler contexts. It
	// is lifecycle state, not a request context.
	scope          context.Context //nolint:containedctx // lifecycle scope, cancelled by Close
	cancel         context.CancelCauseFunc
	closed         atomic.Bool
	done           chan struct{}
	closeOnce      sync.Once
	finished       chan struct{}
	closeErr       error
	pumpDone       chan struct{}
	life           lifecycle
	closeTransport func() error
}

// A ruleSet is immutable after publication. Its identity changes on
// every SetRules, even when reinstalling the same rules.
type ruleSet struct{ before, after []Case }

// NewSession starts a conversation over t and takes ownership of t only
// when it succeeds. t.Close must interrupt a blocked Read and Write.
// Options are validated before t is used.
func NewSession(t io.ReadWriteCloser, opts ...SessionOption) (*Session, error) {
	if isNil(t) {
		return nil, configError("transport", "nil")
	}
	o, err := applySessionOptions(opts)
	if err != nil {
		return nil, err
	}
	s := &Session{
		id: newID(), t: t, o: o, in: newInbox(), writing: make(chan struct{}, 1),
		closeTransport: sync.OnceValue(func() error { return closeStream(t) }), done: make(chan struct{}), finished: make(chan struct{}),
		pumpDone: make(chan struct{}), rxFilter: o.filter, life: newLifecycle(),
		pending: vt.NewBuffer(o.terminal),
	}
	if o.charset != nil {
		s.enc = o.charset.NewEncoder()
		if s.enc == nil || isNil(s.enc.Transformer) {
			return nil, configError("charset", "nil encoder")
		}
		s.dec = newStreamDecoder(o.charset)
		if s.dec == nil {
			return nil, configError("charset", "nil decoder")
		}
	}
	if s.rxFilter.Active() {
		s.redactGen.Store(1)
	}
	if o.tap != nil {
		s.txFilter = s.rxFilter.Clone()
		s.tap = &tapState{}
	}
	s.scope, s.cancel = context.WithCancelCause(context.Background())
	s.log = o.logger.With("session", s.id, "label", o.label)
	s.logOpened(s.scope)
	s.emit(s.scope, Event{Op: OpOpen})
	s.rules.Store(&ruleSet{before: o.before, after: o.after})
	s.o.before, s.o.after = nil, nil // let SetRules release the initial handlers
	if o.keepalive > 0 {
		s.life.keepaliveDone = make(chan struct{})
		go s.keepalive(s.scope, o.keepalive)
	}
	go s.readLoop()
	return s, nil
}

func closeStream(t io.Closer) error { return transportCall(t.Close) }

// Isolate infrequent transport controls, including Close. A callback may
// use Goexit, which recover alone cannot contain. Always join its goroutine
// before returning control or releasing the writer.
func transportCall(call func() error) (err error) {
	done := make(chan struct{})
	go func() {
		returned := false
		defer func() {
			if !returned {
				err = transportFault(recover())
			}
			close(done)
		}()
		err = call()
		returned = true
	}()
	<-done
	return err
}

// ID returns the process-unique session identifier used in events.
func (s *Session) ID() string { return s.id }

// Label returns the peer label set with WithLabel.
func (s *Session) Label() string { return s.o.label }

// Close interrupts pending reads, writes and waits, joins the read pump
// and flushes any pending redacted bytes to the tap. It does not wait for
// case handlers. Repeated calls return the same error.
func (s *Session) Close() error {
	s.startClose(ErrClosed)
	<-s.finished
	return s.closeErr
}

// Redact masks secrets in tap and interactive output from
// now on; Results keep the raw bytes. Register a secret before it is sent
// or received.
func (s *Session) Redact(secrets ...string) error {
	s.redactMu.Lock()
	defer s.redactMu.Unlock()
	if err := s.rxFilter.AddSecrets(secrets...); err != nil {
		return &ConfigError{Option: "secret", Reason: "empty", Cause: err}
	}
	if s.txFilter != nil {
		s.txFilter.Sync(s.rxFilter)
	}
	s.redactGen.Add(1)
	return nil
}

// RedactPattern masks the submatches of re on each LF-delimited line,
// or the whole match if re has no groups. A partial line can delay
// tap output in both directions to preserve conversation order.
func (s *Session) RedactPattern(re *regexp.Regexp) error {
	if re == nil {
		return configError("redact pattern", "nil")
	}
	s.redactMu.Lock()
	defer s.redactMu.Unlock()
	s.rxFilter.AddRule(re)
	if s.txFilter != nil {
		s.txFilter.AddRule(re)
	}
	s.redactGen.Add(1)
	return nil
}

// Rules returns copies of the session's Before and After rules.
func (s *Session) Rules() (before, after []Case) {
	rs := s.rules.Load()
	return slices.Clone(rs.before), slices.Clone(rs.after)
}

// SetRules atomically replaces the Before and After rules. A running wait
// switches at its next scan with fresh counters for the new rules.
func (s *Session) SetRules(before, after []Case) error {
	if err := validateRules(before); err != nil {
		return err
	}
	if err := validateRules(after); err != nil {
		return err
	}
	s.rules.Store(&ruleSet{before: slices.Clone(before), after: slices.Clone(after)})
	return nil
}

// String identifies the session without payload.
func (s *Session) String() string { return fmt.Sprintf("expect.Session(%s)", s.id) }

// GoString is String.
func (s *Session) GoString() string { return s.String() }

func (s *Session) startClose(cause error) {
	s.closeAfter(cause, nil)
}

// closeAfter interrupts I/O immediately. The event that retired the
// session must reach observers before OpClose.
func (s *Session) closeAfter(cause error, reported <-chan struct{}) {
	s.closeOnce.Do(func() {
		start := time.Now()
		s.end(cause)
		s.closed.Store(true)
		close(s.done)
		s.cancel(cause)
		go func() {
			defer close(s.finished)
			err := s.closeTransport()
			s.joinPump(s.scope)
			if s.life.keepaliveDone != nil {
				<-s.life.keepaliveDone
			}
			if reported != nil {
				<-reported
			}
			s.closeErr = streamFailure("close transport", err)
			defer func() {
				s.emit(s.scope, Event{Op: OpClose, Duration: time.Since(start), Err: classify(s.closeErr)})
				s.logClosed(s.scope, s.closeErr)
			}()
			s.flushTap()
		}()
	})
}

// onClose watches the session lifetime independently of the caller's
// context. A peer EOF alone still permits reads from the pending buffer.
func (s *Session) onClose(f func()) func() bool {
	return context.AfterFunc(s.scope, f)
}

// scoped returns ctx bounded by the session lifetime.
func (s *Session) scoped(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := s.onClose(cancel)
	return ctx, func() { stop(); cancel() }
}

// closedErr turns an interruption caused by Close into ErrClosed.
func (s *Session) closedErr(err error) error {
	if err == nil || !s.closed.Load() || errors.Is(err, ErrClosed) {
		return err
	}
	// A failed reply may itself have retired the session. Session.Err
	// records the first input error, which could be an earlier EOF.
	if errors.Is(err, context.Cause(s.scope)) {
		return err
	}
	return errors.Join(ErrClosed, err)
}

func newID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func isNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() { //nolint:exhaustive // only nillable kinds can hide a typed nil
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return rv.IsNil()
	}
	return false
}
