package expect_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
	"github.com/gatework/expect/record"
)

func TestNewSession_RequiredOpenEventFailureLeavesTransport(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		sink := &recordFailureSink{err: errors.New("recording unavailable")}
		sink.fail.Store(true)
		rec := requiredRecorder(t, record.FormatJSONL, sink)
		local, remote := net.Pipe()
		defer local.Close()
		defer remote.Close()
		s, err := expect.NewSession(local, expect.WithRecorder(rec))
		if s != nil {
			_ = s.Close()
			t.Fatal("session accepted a failed required opening event")
		}
		if !errors.Is(err, sink.err) || !sink.closed.Load() {
			t.Fatalf("open err=%v sink closed=%t", err, sink.closed.Load())
		}
		written := make(chan error, 1)
		go func() {
			_, err := io.WriteString(local, "usable")
			written <- err
		}()
		var p [6]byte
		if _, err := io.ReadFull(remote, p[:]); err != nil || string(p[:]) != "usable" {
			t.Fatalf("constructor closed its caller's transport: %v", err)
		}
		if err := <-written; err != nil {
			t.Fatal(err)
		}
	})
}

func TestSession_RequiredRecordingFailureRetires(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		format record.Format
	}{
		{"receiving text", record.FormatLog},
		{"logging a completed send", record.FormatJSONL},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				sink := &recordFailureSink{err: errors.New("recording unavailable")}
				s, p := pipe(t, expect.WithRecorder(requiredRecorder(t, tt.format, sink)))
				sink.fail.Store(true)
				switch tt.format {
				case record.FormatLog:
					p.say("received")
				case record.FormatJSONL:
					go p.hear("send")
					n, err := s.Send(t.Context(), "send")
					var write *expect.WriteError
					if n != 4 || !errors.As(err, &write) || write.Written != n || !errors.Is(err, sink.err) {
						t.Fatalf("send returned %d, %v", n, err)
					}
					if !errors.Is(s.Err(), write) {
						t.Fatalf("session lost the admitted write: %v", s.Err())
					}
				case record.FormatCast:
					t.Fatal("unused case")
				}
				<-s.Done()
				if !errors.Is(s.Err(), sink.err) {
					t.Fatalf("session end cause: %v", s.Err())
				}
				if err := p.conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil && !errors.Is(err, io.ErrClosedPipe) {
					t.Fatal(err)
				}
				var b [1]byte
				if _, err := p.conn.Read(b[:]); !errors.Is(err, io.EOF) {
					t.Fatalf("transport stayed open: %v", err)
				}
				if err := s.Close(); !errors.Is(err, sink.err) || !sink.closed.Load() {
					t.Fatalf("close err=%v sink closed=%t", err, sink.closed.Load())
				}
			})
		})
	}
}

// Pause the send event before the JSONL handler receives it. Even when
// transport shutdown is instant, the failed send belongs before Close.
func TestSession_FailedSendEventBeforeClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		sink := &eventBuffer{}
		log := &sendLogger{started: make(chan struct{}), release: make(chan struct{})}
		c := &chunkWriter{chunkConn: newChunkConn(nil), failAt: 1}
		s, err := expect.NewSession(c, expect.WithLogger(slog.New(log)),
			expect.WithRecorder(requiredRecorder(t, record.FormatJSONL, sink)))
		if err != nil {
			t.Fatal(err)
		}
		sent := make(chan error, 1)
		go func() { _, err := s.Send(t.Context(), "x"); sent <- err }()
		<-log.started
		synctest.Wait()
		close(log.release)
		if err := <-sent; !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("send error = %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		send := strings.Index(sink.String(), `"op":"send"`)
		end := strings.Index(sink.String(), `"op":"close"`)
		if send < 0 || end <= send {
			t.Fatalf("JSONL positions: send %d, close %d", send, end)
		}
	})
}

type eventBuffer struct{ bytes.Buffer }

func (*eventBuffer) Close() error { return nil }

func TestSession_RequiredSendFailureObserverOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		sink := &recordFailureSink{err: errors.New("recording unavailable")}
		events := make(chan expect.Operation, 2)
		observe := func(ev expect.Event) {
			if ev.Op == expect.OpSend {
				// Let a premature close run before publishing this event.
				synctest.Wait()
			}
			if ev.Op == expect.OpSend || ev.Op == expect.OpClose {
				events <- ev.Op
			}
		}
		s, p := pipe(t, expect.WithRecorder(requiredRecorder(t, record.FormatJSONL, sink)), expect.WithObserver(observe))
		sink.fail.Store(true)
		go p.hear("send")
		if _, err := s.Send(t.Context(), "send"); !errors.Is(err, sink.err) {
			t.Fatalf("send error = %v", err)
		}
		if err := s.Close(); !errors.Is(err, sink.err) {
			t.Fatalf("close error = %v", err)
		}
		if a, b := <-events, <-events; a != expect.OpSend || b != expect.OpClose {
			t.Fatalf("observed %v before %v", a, b)
		}
	})
}

type sendLogger struct {
	started, release chan struct{}
}

func (l *sendLogger) Enabled(context.Context, slog.Level) bool { return true }
func (l *sendLogger) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *sendLogger) WithGroup(string) slog.Handler            { return l }
func (l *sendLogger) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "op" && a.Value.String() == expect.OpSend.String() {
			close(l.started)
			<-l.release
			return false
		}
		return true
	})
	return nil
}

func TestSession_RequiredMatchRecordingFailure(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		local bool
	}{
		{name: "peer output"},
		{name: "operator input", local: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sink := &recordFailureSink{err: errors.New("recording unavailable")}
			s, p := pipe(t, expect.WithRecorder(requiredRecorder(t, record.FormatJSONL, sink)))
			sink.fail.Store(true)
			c := lit("trigger", "!")
			c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
				t.Error("handler ran after its required match event failed")
				return expect.Return, nil
			}
			var err error
			if tt.local {
				in := io.NopCloser(strings.NewReader("!"))
				err = s.Interact(t.Context(), in, io.Discard, expect.WithInteractInputCases(c))
			} else {
				p.say("!")
				_, err = s.Expect(t.Context(), []expect.Case{c})
			}
			if !errors.Is(err, sink.err) || !errors.Is(s.Err(), sink.err) {
				t.Fatalf("match error = %v, session error = %v", err, s.Err())
			}
		})
	}
}

func TestSession_RequiredCompletionFailure(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"expect", "poll", "background", "group", "relay", "interact", "drain"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				sink := &recordFailureSink{err: errors.New("recording unavailable")}
				s, p := pipe(t, expect.WithRecorder(requiredRecorder(t, record.FormatJSONL, sink)))
				c := lit("prompt", "#")
				c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					sink.fail.Store(true) // the match was recorded, the completion will fail
					return expect.Return, nil
				}
				cases := []expect.Case{c}
				p.say("#")
				synctest.Wait()
				ctx := t.Context()
				var err error
				switch name {
				case "expect":
					_, err = s.Expect(ctx, cases)
				case "poll":
					_, err = s.Poll(ctx, cases)
				case "background":
					b, startErr := s.StartBackground(ctx, cases)
					if startErr != nil {
						t.Fatal(startErr)
					}
					_, err = b.Wait(ctx)
				case "group":
					g, createErr := expect.NewGroup(s)
					if createErr != nil {
						t.Fatal(createErr)
					}
					_, _, err = g.Expect(ctx, cases)
				case "relay", "interact":
					err = forwardPending(ctx, s, io.Discard, cases, name == "relay")
				case "drain":
					sink.fail.Store(true)
					_, err = s.Drain(ctx, time.Millisecond)
				}
				if !errors.Is(err, sink.err) || !errors.Is(s.Err(), sink.err) {
					t.Fatalf("operation returned %v, session error = %v", err, s.Err())
				}
			})
		})
	}
}

func TestSession_CloseCancelsContextSinkWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		sink := &blockedContextSink{started: make(chan struct{})}
		rec, err := record.New(record.Config{
			Enabled: true, Required: true, Formats: []record.Format{record.FormatLog}, SinkTimeout: time.Hour,
			OpenSinkContext: func(_ context.Context, _, _, _ string, _ time.Time) (record.ContextSink, error) {
				return sink, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		s, peer := pipe(t, expect.WithRecorder(rec))
		peer.say("received\n")
		<-sink.started
		start := time.Now()
		err = s.Close()
		if time.Since(start) != 0 || !errors.Is(err, context.Canceled) || !sink.closed {
			t.Fatalf("close took %v, sink closed=%t, err=%v", time.Since(start), sink.closed, err)
		}
	})
}

type blockedContextSink struct {
	started chan struct{}
	closed  bool // read after Session.Close joins the recorder
}

func (s *blockedContextSink) WriteContext(ctx context.Context, _ []byte) (int, error) {
	close(s.started)
	<-ctx.Done()
	return 0, ctx.Err()
}

func (s *blockedContextSink) CloseContext(ctx context.Context) error {
	s.closed = true
	return ctx.Err()
}

type recordFailureSink struct {
	err    error
	fail   atomic.Bool
	closed atomic.Bool
}

func (s *recordFailureSink) Write(p []byte) (int, error) {
	if s.fail.Load() {
		return 0, s.err
	}
	return len(p), nil
}

func (s *recordFailureSink) Close() error {
	s.closed.Store(true)
	return nil
}

func requiredRecorder(t *testing.T, format record.Format, sink io.WriteCloser) *record.Recorder {
	t.Helper()
	r, err := record.New(record.Config{Enabled: true, Required: true, Formats: []record.Format{format},
		OpenSink: func(_, _, _ string, _ time.Time) (io.WriteCloser, error) { return sink, nil }})
	if err != nil {
		t.Fatal(err)
	}
	return r
}
