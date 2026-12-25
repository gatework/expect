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
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/text/encoding"

	"github.com/gatework/expect/internal/redact"
	"github.com/gatework/expect/internal/vt"
	"github.com/gatework/expect/record"
)

const readSize = 32 << 10

// Mask is the text that replaces a redacted secret in transcripts and
// interactive output.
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
	tr  *record.Transcript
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

	rules   atomic.Pointer[ruleSet]
	rulesMu sync.Mutex // serializes SetRules

	writing      chan struct{}     // serializes writes and guards enc
	interrupting atomic.Bool       // a canceled writer is closing the transport
	enc          *encoding.Encoder // WithCharset encoder, or nil
	dec          *streamDecoder    // WithCharset decoder, owned by the read pump

	diagMu   sync.Mutex // guards the redaction filters and the transcript writes
	rxFilter *redact.Filter
	txFilter *redact.Filter
	dialogue *redact.Duplex // nil when recording is disabled
	// redactGen changes whenever secrets or rules are added, so copies of
	// rxFilter held by Interact and Relay can catch up.
	redactGen atomic.Uint64

	// scope ends when the session closes; it bounds handler contexts. It
	// is lifecycle state, not a request context.
	scope          context.Context //nolint:containedctx // lifecycle scope, cancelled by Close
	cancel         context.CancelFunc
	closed         atomic.Bool
	done           chan struct{}
	closeOnce      sync.Once
	finished       chan struct{}
	closeErr       error
	pumpDone       chan struct{}
	life           lifecycle
	closeTransport func() error
}

type ruleSet struct {
	before, after []Case
	version       uint64
}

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
	rec, err := o.resolveRecorder()
	if err != nil {
		return nil, err
	}
	s := &Session{
		id: newID(), t: t, o: o, in: newInbox(), writing: make(chan struct{}, 1),
		closeTransport: sync.OnceValue(t.Close), done: make(chan struct{}), finished: make(chan struct{}),
		pumpDone: make(chan struct{}), rxFilter: redact.New(""), txFilter: redact.New(""), life: newLifecycle(),
		pending: vt.NewBuffer(o.terminal),
	}
	if o.charset != nil {
		s.enc, s.dec = o.charset.NewEncoder(), newStreamDecoder(o.charset)
	}
	// The scope belongs to the session and lasts until Close.
	s.scope, s.cancel = context.WithCancel(context.Background())
	s.tr, err = rec.OpenContext(s.scope, record.Meta{Session: s.id, Label: o.label, Width: o.cols, Height: o.rows})
	if err != nil {
		s.cancel()
		return nil, &ConfigError{Option: "recorder", Reason: "cannot open transcript", Cause: err}
	}
	if rec.Enabled() {
		s.dialogue = &redact.Duplex{}
	}
	if err := s.openLog(); err != nil {
		s.cancel()
		return nil, &ConfigError{Option: "recorder", Reason: "cannot record session open", Cause: err}
	}
	s.rules.Store(&ruleSet{before: o.before, after: o.after})
	if o.keepalive > 0 {
		s.life.keepaliveDone = make(chan struct{})
		go s.keepalive(s.scope, o.keepalive)
	}
	go s.readLoop()
	return s, nil
}

// ID returns the process-unique session identifier used in events and
// transcript names.
func (s *Session) ID() string { return s.id }

// Label returns the peer label set with WithLabel.
func (s *Session) Label() string { return s.o.label }

// Transcript returns the files recording this session; empty when
// recording is off.
func (s *Session) Transcript() []string { return s.tr.Paths() }

// Close interrupts pending reads, writes and waits. It closes the transport,
// joins the read pump and flushes the transcript. For context-aware transcript
// destinations, it cancels active writes and gives finalization its own deadlines.
// It does not wait for handlers to return. Close is idempotent and
// returns the same error each time.
func (s *Session) Close() error {
	s.startClose(ErrClosed)
	<-s.finished
	return s.closeErr
}

// Redact masks secrets in the transcript and in interactive output from
// now on; Results keep the raw bytes. Register a secret before it is sent
// or received.
func (s *Session) Redact(secrets ...string) error {
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	if err := s.rxFilter.AddSecrets(secrets...); err != nil {
		return &ConfigError{Option: "secret", Reason: "empty", Cause: err}
	}
	defer s.redactGen.Add(1)
	return s.txFilter.AddSecrets(secrets...)
}

// RedactPattern masks the submatches of re on each LF-delimited line,
// or the whole match if re has no groups. A partial line can delay
// transcript output in both directions to preserve conversation order.
func (s *Session) RedactPattern(re *regexp.Regexp) error {
	if re == nil {
		return configError("redact pattern", "nil")
	}
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	s.rxFilter.AddRule(re)
	s.txFilter.AddRule(re)
	s.redactGen.Add(1)
	return nil
}

// Rules returns copies of the session's Before and After rules.
func (s *Session) Rules() (before, after []Case) {
	rs := s.rules.Load()
	return append([]Case(nil), rs.before...), append([]Case(nil), rs.after...)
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
	s.rulesMu.Lock()
	defer s.rulesMu.Unlock()
	old := s.rules.Load()
	s.rules.Store(&ruleSet{before: append([]Case(nil), before...), after: append([]Case(nil), after...), version: old.version + 1})
	return nil
}

// String identifies the session without payload.
func (s *Session) String() string { return fmt.Sprintf("expect.Session(%s)", s.id) }

// GoString is String.
func (s *Session) GoString() string { return s.String() }

// openLog records the opening events before committing transport ownership.
func (s *Session) openLog() error {
	s.log = slog.New(slog.NewMultiHandler(s.o.logger.Handler(), s.tr.Handler())).With("session", s.id, "label", s.o.label)
	s.logOpened(s.scope)
	if err := s.emit(s.scope, Event{Op: OpOpen}); err != nil {
		return s.tr.Close()
	}
	return nil
}

func (s *Session) startClose(cause error) {
	s.closeAfter(cause, nil)
}

// closeAfter interrupts I/O immediately. The event that retired the
// session must reach the transcript and observers before OpClose.
func (s *Session) closeAfter(cause error, reported <-chan struct{}) {
	s.closeOnce.Do(func() {
		start := time.Now()
		s.end(cause)
		s.closed.Store(true)
		close(s.done)
		s.cancel()
		s.tr.InterruptWrites()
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
			// finishTranscript returns any failure of the close event.
			_ = s.emit(s.scope, Event{Op: OpClose, Duration: time.Since(start), Err: classify(err)})
			s.logClosed(s.scope, err)
			s.closeErr = errors.Join(streamFailure("close transport", err), s.finishTranscript())
		}()
	})
}

// readLoop is the only reader of the transport. It exits on a read error
// or when the session closes.
func (s *Session) readLoop() {
	defer close(s.pumpDone)
	var buf []byte
	for {
		if len(buf) == 0 {
			buf = s.in.buffer()
		}
		n, err := s.t.Read(buf)
		if err != nil && err != io.EOF { //nolint:errorlint // only bare EOF has no private transport details
			err = streamFailure("read transport", err)
		}
		if n > 0 || err != nil && s.dec != nil {
			var p []byte
			p, err = s.decodeInput(buf[:n], err)
			if s.dec == nil {
				// The inbox owns this prefix. Normalization may have
				// shortened it. A decoder supplies its own storage.
				buf = buf[len(p):]
			}
			if !s.receive(p) {
				return
			}
		}
		if err != nil {
			if s.interrupting.Load() {
				// Closing the transport to cancel a write also wakes Read.
				// Let the writer publish its count and cause first.
				<-s.done
			}
			if s.closed.Load() {
				err = errors.Join(ErrClosed, err)
			}
			s.endInput(err)
			return
		}
	}
}

// endInput publishes the read failure and Done together. A Poll started
// after Done must see the terminal error on its first snapshot.
func (s *Session) endInput(err error) {
	b := s.in
	b.mu.Lock()
	defer b.mu.Unlock()
	b.err = err
	s.end(err)
	b.signal()
}

// receive records the decoded input before publishing it to a receiver.
func (s *Session) receive(p []byte) bool {
	if err := s.record(s.rxFilter, p); err != nil {
		s.endInput(err)
		s.startClose(err)
		return false
	}
	s.noteReceived(len(p))
	if len(p) > 0 && !s.in.put(p, s.done) {
		s.endInput(ErrClosed)
		return false
	}
	return true
}

// decodeInput normalizes a read in place and optionally decodes it into
// separate storage. A decoder error replaces a clean EOF and preserves
// an independent read failure.
func (s *Session) decodeInput(p []byte, readErr error) ([]byte, error) {
	p = s.normalize(p)
	if s.dec == nil {
		return p, readErr
	}
	decoded, err := s.dec.decode(p, readErr != nil)
	if err == nil {
		return decoded, readErr
	}
	if readErr != nil && !cleanEOF(readErr) {
		err = errors.Join(err, readErr)
	}
	return decoded, err
}

// normalize applies the input filters in the read pump's scratch buffer.
func (s *Session) normalize(p []byte) []byte {
	if !s.o.stripParity && !s.o.removeNulls {
		return p
	}
	out := p[:0]
	for _, c := range p {
		if s.o.stripParity {
			c &= 0x7f
		}
		if c == 0 && s.o.removeNulls {
			continue
		}
		out = append(out, c)
	}
	return out
}

func (s *Session) record(f *redact.Filter, p []byte) error {
	if s.dialogue == nil {
		return nil
	}
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	return s.dialogue.Append(f, p, s.recordFiltered)
}

// recordFiltered writes a turn while diagMu is held. Either direction
// may become ready when a partial line is completed.
func (s *Session) recordFiltered(f *redact.Filter, p []byte) error {
	if f == s.txFilter {
		return s.tr.Sent(p)
	}
	return s.tr.Received(p)
}

func (s *Session) finishTranscript() error {
	if s.dialogue == nil {
		return s.tr.Close()
	}
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	return errors.Join(s.dialogue.Finish(s.recordFiltered), s.tr.Close())
}

// resolveRecorder returns the configured recorder or the environment
// default.
func (o *sessionOptions) resolveRecorder() (*record.Recorder, error) {
	if o.recorderSet {
		return o.recorder, nil
	}
	c, err := record.ConfigFromEnv()
	if err != nil {
		return nil, &ConfigError{Option: "recorder", Reason: "environment", Cause: err}
	}
	c.Logger = o.logger
	r, err := record.New(c)
	if err != nil {
		return nil, &ConfigError{Option: "recorder", Reason: "configuration", Cause: err}
	}
	return r, nil
}

// scoped returns ctx bounded by the session lifetime.
func (s *Session) scoped(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.scope, cancel)
	return ctx, func() { stop(); cancel() }
}

// closedErr turns an interruption caused by Close into ErrClosed.
func (s *Session) closedErr(err error) error {
	if err != nil && s.closed.Load() && !errors.Is(err, ErrClosed) {
		return errors.Join(ErrClosed, err)
	}
	return err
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
