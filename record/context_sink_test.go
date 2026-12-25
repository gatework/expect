package record_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect/record"
)

type deadlineSink struct {
	bytes.Buffer
	write func(context.Context) error
	close func(context.Context) error
}

func (s *deadlineSink) WriteContext(ctx context.Context, p []byte) (int, error) {
	if s.write != nil {
		return 0, s.write(ctx)
	}
	return s.Write(p)
}

func (s *deadlineSink) CloseContext(ctx context.Context) error {
	if s.close != nil {
		return s.close(ctx)
	}
	return nil
}

func waitDeadline(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestContextSinkDeadlines(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"open", "write", "close"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				sink := &deadlineSink{}
				switch operation {
				case "write":
					sink.write = waitDeadline
				case "close":
					sink.close = waitDeadline
				}
				r, err := record.New(record.Config{
					Enabled: true, Required: true, Formats: []record.Format{record.FormatLog}, SinkTimeout: time.Millisecond,
					OpenSinkContext: func(ctx context.Context, _, _, _ string, _ time.Time) (record.ContextSink, error) {
						if operation == "open" {
							return nil, waitDeadline(ctx)
						}
						return sink, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				tr, err := r.OpenContext(t.Context(), record.Meta{})
				if err == nil {
					err = errors.Join(tr.Received([]byte("data\n")), tr.Close())
				}
				if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Millisecond {
					t.Fatalf("%s returned after %v: %v", operation, time.Since(start), err)
				}
			})
		})
	}
}

func TestOpenContext_CancelClosesOpenedSinks(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var closed bool
	sink := &deadlineSink{close: func(ctx context.Context) error {
		closed = true
		return ctx.Err()
	}}
	r, err := record.New(record.Config{
		Enabled: true, Required: true, Formats: []record.Format{record.FormatCast, record.FormatLog},
		OpenSinkContext: func(ctx context.Context, _, _, format string, _ time.Time) (record.ContextSink, error) {
			if format == string(record.FormatCast) {
				return sink, nil
			}
			cancel()
			return nil, waitDeadline(ctx)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.OpenContext(ctx, record.Meta{})
	if !errors.Is(err, context.Canceled) || !closed {
		t.Fatalf("previous sink closed=%t, err=%v", closed, err)
	}
}

func TestOptionalContextSinkDropsOnlyFailedFormat(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		slow := &deadlineSink{write: waitDeadline}
		fast := &deadlineSink{}
		r, err := record.New(record.Config{
			Enabled: true, Formats: []record.Format{record.FormatCast, record.FormatLog}, SinkTimeout: time.Millisecond,
			OpenSinkContext: func(_ context.Context, _, _, format string, _ time.Time) (record.ContextSink, error) {
				if format == string(record.FormatLog) {
					return slow, nil
				}
				return fast, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		tr, err := r.OpenContext(t.Context(), record.Meta{})
		if err != nil {
			t.Fatal(err)
		}
		if err := tr.Received([]byte("first\n")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second + 2*time.Millisecond)
		if err := tr.Received([]byte("second\n")); err != nil {
			t.Fatal(err)
		}
		if err := tr.Close(); err != nil {
			t.Fatal(err)
		}
		cast, err := record.ReadCast(fast)
		if err != nil {
			t.Fatal(err)
		}
		if len(cast.Frames) != 2 || cast.Frames[0].Data != "first\n" || cast.Frames[1].Data != "second\n" {
			t.Fatalf("remaining format has %d frames with mismatched contents", len(cast.Frames))
		}
	})
}

func TestRecorder_RejectsNilSinkPointers(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"plain", "context"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := record.Config{Enabled: true, Required: true, Formats: []record.Format{record.FormatLog}}
			if name == "plain" {
				cfg.OpenSink = func(_, _, _ string, _ time.Time) (io.WriteCloser, error) {
					return (*failedSink)(nil), nil
				}
			} else {
				cfg.OpenSinkContext = func(context.Context, string, string, string, time.Time) (record.ContextSink, error) {
					return (*deadlineSink)(nil), nil
				}
			}
			r, err := record.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.Open(record.Meta{}); err == nil {
				t.Fatal("accepted nil destination")
			}
		})
	}
}
