package expect_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

func TestObserverPanicIsolated(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		seen := make(chan expect.Operation, 2)
		s, _ := pipe(t, expect.WithObserver(
			func(expect.Event) { panic("private") },
			func(e expect.Event) { seen <- e.Op },
		))
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if <-seen != expect.OpOpen || <-seen != expect.OpClose {
			t.Fatal("observer after panic did not receive lifecycle events")
		}
	})
}

func TestRedactionHidesLoggedSendSizeOnly(t *testing.T) {
	t.Parallel()
	const line = "private-example"
	for _, mode := range []string{"none", "initial", "dynamic"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var logs logSink
			var sent int
			opts := []expect.SessionOption{expect.WithLogger(slog.New(&logs)), expect.WithObserver(func(e expect.Event) {
				if e.Op == expect.OpSend {
					sent = e.Bytes
				}
			})}
			if mode == "initial" {
				opts = append(opts, expect.WithRedaction([]string{line}))
			}
			s, err := expect.NewSession(&chunkWriter{chunkConn: newChunkConn(nil)}, opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if mode == "dynamic" {
				if err := s.Redact(line); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Send(t.Context(), line); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if _, _, logged := logs.findWith("expect: session closed", "bytes_out"); logged != (mode == "none") {
				t.Fatal("unexpected send size in close summary")
			}
			_, attrs, logged := logs.findWith("expect: event", "bytes")
			if logged != (mode == "none") || logged && attrs["bytes"].Int64() != int64(len(line)) {
				t.Fatal("unexpected send size in session log")
			}
			if _, _, logged := logs.findWith("expect: session closed", "bytes_in"); logged != (mode == "none") {
				t.Fatal("unexpected receive size in close summary")
			}
			if sent != len(line) || s.Stats().Sent != int64(len(line)) {
				t.Fatal("local byte accounting changed")
			}
		})
	}
}

func TestObserverExitReleasesWorkers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var background, keepalive bool
		s, p := pipe(t, expect.WithKeepalive(time.Minute), expect.WithObserver(func(e expect.Event) {
			if e.Op == expect.OpBackground {
				background = true
				runtime.Goexit()
			}
			if e.Op == expect.OpSend {
				keepalive = true
				runtime.Goexit()
			}
		}))
		b, err := s.StartBackground(t.Context(), []expect.Case{lit("ok", "OK")})
		if err != nil {
			t.Fatal(err)
		}
		p.say("OK")
		if r, err := b.Wait(t.Context()); err != nil || r.Name != "ok" || !background {
			t.Fatalf("background completion lost: %v", err)
		}
		p.hear("\n")
		synctest.Wait()
		if !keepalive {
			t.Fatal("keepalive observer did not run")
		}
		p.say("ready")
		if _, err := s.Expect(t.Context(), []expect.Case{lit("ok", "ready")}); err != nil {
			t.Fatalf("keepalive retained the receive lease: %v", err)
		}
	})
}

// The send observer must see a failed write before the close event,
// even when the transport closes while the logger is still running.
func TestSession_FailedSendEventBeforeClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		events := make(chan expect.Operation, 3)
		log := &sendLogger{started: make(chan struct{}), release: make(chan struct{})}
		c := &chunkWriter{chunkConn: newChunkConn(nil), failAt: 1}
		s, err := expect.NewSession(c, expect.WithLogger(slog.New(log)),
			expect.WithObserver(func(e expect.Event) { events <- e.Op }))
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
		for _, want := range []expect.Operation{expect.OpOpen, expect.OpSend, expect.OpClose} {
			if got := <-events; got != want {
				t.Fatalf("got %s, want %s", got, want)
			}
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
