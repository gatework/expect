package expect

import (
	"errors"
	"slices"
	"unicode/utf8"

	"golang.org/x/text/encoding"
	"golang.org/x/text/transform"
)

// streamDecoder decodes a device charset to UTF-8 across chunks: a
// character split between reads is held until it is complete. It belongs
// to the read pump.
type streamDecoder struct {
	t     transform.Transformer
	carry []byte
}

func newStreamDecoder(enc encoding.Encoding) *streamDecoder {
	dec := enc.NewDecoder()
	if dec == nil || isNil(dec.Transformer) {
		return nil
	}
	dec.Reset()
	return &streamDecoder{t: dec}
}

// decode returns the UTF-8 prefix even when the decoder rejects the
// following bytes. Only an incomplete non-final input may be retried.
func (d *streamDecoder) decode(p []byte, final bool) ([]byte, error) {
	src := p
	if len(d.carry) > 0 {
		d.carry = append(d.carry, p...)
		src = d.carry
		d.carry = d.carry[:0]
	}
	// Allow a full read of carry and up to four UTF-8 bytes per input
	// byte. A faulty codec cannot grow the pump beyond the inbox budget.
	out, rest, err := transformChunk(d.t, src, final, 2*len(src)+utf8.UTFMax, readAhead)
	// State shifts can reduce a whole read to a few bytes. Only decoded
	// bytes count towards inbox backpressure, so release oversized storage.
	if cap(out) > utf8.UTFMax*(len(out)+1) {
		out = slices.Clone(out)
	}
	if !final && len(rest) <= readSize && errors.Is(err, transform.ErrShortSrc) && !errors.Is(err, errTransformCount) {
		d.carry = append(d.carry, rest...)
		return out, nil
	}
	if err != nil {
		return out, &decodeError{err}
	}
	return out, nil
}

var errTransformCount = errors.New("expect: invalid charset transform count")

// transformChunk checks the Transform contract before slicing or accepting
// a result. In particular, success must account for the entire input.
func transformChunk(t transform.Transformer, src []byte, final bool, size, limit int) ([]byte, []byte, error) {
	dst := make([]byte, size)
	written := 0
	for {
		nDst, nSrc, err := t.Transform(dst[written:], src, final)
		if nDst < 0 || nDst > len(dst)-written || nSrc < 0 || nSrc > len(src) || err == nil && nSrc != len(src) {
			return dst[:written], nil, errors.Join(errTransformCount, err)
		}
		written += nDst
		src = src[nSrc:]
		if !errors.Is(err, transform.ErrShortDst) || len(dst) >= limit {
			return dst[:written], src, err
		}
		// A transformer can need more space before its first rune.
		dst = slices.Grow(dst, 1)
		dst = dst[:min(cap(dst), limit)]
	}
}

// A caller-supplied decoder may include input bytes in its error.
type decodeError struct{ cause error }

func (e *decodeError) Error() string    { return "expect: cannot decode peer input" }
func (e *decodeError) GoString() string { return e.Error() }
func (e *decodeError) Unwrap() error    { return e.cause }

// encodeText converts UTF-8 text to the session charset; without one it
// returns the bytes unchanged.
func (s *Session) encodeText(p []byte) ([]byte, error) {
	if s.enc == nil {
		return p, nil
	}
	s.enc.Reset()
	// Leave room for a UTF-32 byte order mark even on a full ASCII send.
	limit := max(readAhead, utf8.UTFMax*(len(p)+1))
	out, _, err := transformChunk(s.enc, p, true, len(p), limit)
	if err != nil {
		return nil, ErrUnencodable
	}
	return out, nil
}
