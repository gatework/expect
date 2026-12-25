package expect

import (
	"bytes"
	"io"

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
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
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
	o.s.diagMu.Lock()
	defer o.s.diagMu.Unlock()
	o.f.Sync(o.s.rxFilter)
	o.gen = o.s.redactGen.Load()
}

// writeOutput reports partial delivery without retrying a borrowed writer.
func writeOutput(dst io.Writer, p []byte) error {
	if len(p) == 0 {
		return nil
	}
	n, err := dst.Write(p)
	if err != nil {
		return &streamError{op: "write output", cause: err}
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	return nil
}
