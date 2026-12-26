package expect_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"

	"github.com/gatework/expect"
)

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
