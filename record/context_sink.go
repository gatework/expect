package record

import (
	"context"
	"io"
	"sync"
	"time"
)

// ContextSink is an application-owned transcript destination. WriteContext
// follows io.Writer's byte-count and slice ownership rules. Both methods
// must return when ctx ends. The recorder serializes calls on the stream.
type ContextSink interface {
	WriteContext(ctx context.Context, p []byte) (int, error)
	CloseContext(ctx context.Context) error
}

// timedSink adapts a ContextSink to the existing buffered format writers.
// It never starts a per-write goroutine.
type timedSink struct {
	dst     ContextSink
	timeout time.Duration
	mu      sync.Mutex // guards active, which InterruptWrites can cancel
	active  context.CancelFunc
}

func (s *timedSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	s.active = cancel
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.active = nil
		s.mu.Unlock()
		cancel()
	}()
	n, err := s.dst.WriteContext(ctx, p)
	if err == nil && n < len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		err = &sinkError{op: "write", cause: err}
	}
	return n, err
}

func (s *timedSink) Close() error {
	// Finalization has its own budget after an interrupted write.
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if err := s.dst.CloseContext(ctx); err != nil {
		return &sinkError{op: "close", cause: err}
	}
	return nil
}

func (s *timedSink) interrupt() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		s.active()
	}
}

// sinkError preserves the cause for errors.Is without putting a
// storage driver's message in a transcript error or diagnostic.
type sinkError struct {
	op    string
	cause error
}

func (e *sinkError) Error() string    { return "transcript destination " + e.op + " failed" }
func (e *sinkError) GoString() string { return e.Error() }
func (e *sinkError) Unwrap() error    { return e.cause }
