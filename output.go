package expect

import (
	"bytes"
	"io"
	"slices"
	"sync"

	"github.com/gatework/expect/internal/redact"
)

// outputFilter is a copy of the receive filter for one output stream
// (Interact or Relay output) that follows later Redact calls.
type outputFilter struct {
	s   *Session
	f   *redact.Filter
	gen uint64
}

func (s *Session) newOutputFilter() *outputFilter {
	s.redactMu.Lock()
	defer s.redactMu.Unlock()
	return &outputFilter{s: s, f: s.rxFilter.Clone(), gen: s.redactGen.Load()}
}

// Append filters p with the current secrets.
func (o *outputFilter) Append(p []byte) []byte {
	o.sync()
	return o.f.Append(p)
}

// Skip retains redaction context for bytes omitted from the output.
func (o *outputFilter) Skip(p []byte) []byte {
	o.sync()
	return o.f.Skip(p)
}

// Finish uses the rest of a buffered line as redaction context when a
// returning case cuts it short. The suffix stays with the next receiver.
func (o *outputFilter) Finish(tail []byte, final bool) []byte {
	o.sync()
	var out []byte
	if len(tail) > 0 && o.f.Active() {
		if i := bytes.IndexByte(tail, '\n'); i >= 0 {
			tail = tail[:i+1]
		}
		out = o.f.Skip(tail)
	}
	if !final {
		o.f.MaskPartialEnd()
	}
	return append(out, o.f.Finish()...)
}

// sync adopts secrets and rules added since the last call.
func (o *outputFilter) sync() {
	if o.s.redactGen.Load() == o.gen {
		return
	}
	o.s.redactMu.Lock()
	defer o.s.redactMu.Unlock()
	o.f.Sync(o.s.rxFilter)
	o.gen = o.s.redactGen.Load()
}

// outputWriter remembers failures across normal writes and finalization.
// Only Relay routes sharing an output need the lock.
type outputWriter struct {
	dst io.Writer
	mu  *sync.Mutex
	err error
}

func (w *outputWriter) write(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if w.mu != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
	}
	if w.err == nil {
		// A panic or Goexit must also stop sibling routes using this writer.
		w.err = io.ErrClosedPipe
		// The backing array can contain withheld matches or later input.
		n, err := w.dst.Write(slices.Clip(p))
		switch {
		case err != nil:
			w.err = &streamError{op: "write output", cause: err}
		case n != len(p):
			w.err = io.ErrShortWrite
		default:
			w.err = nil
		}
	}
	return w.err
}
