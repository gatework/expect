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
	d := &streamDecoder{t: enc.NewDecoder()}
	d.t.Reset()
	return d
}

// decode returns the UTF-8 prefix even when the decoder rejects the
// following bytes. Only an incomplete non-final input may be retried.
func (d *streamDecoder) decode(p []byte, final bool) ([]byte, error) {
	src := p
	if len(d.carry) > 0 {
		src = slices.Concat(d.carry, p)
		d.carry = nil
	}
	dst := make([]byte, 2*len(src)+utf8.UTFMax)
	written := 0
	for {
		nDst, nSrc, err := d.t.Transform(dst[written:], src, final)
		written += nDst
		src = src[nSrc:]
		switch {
		case errors.Is(err, transform.ErrShortDst):
			// A transformer can need more space before its first rune.
			dst = slices.Grow(dst, 1)
			dst = dst[:cap(dst)]
			continue
		case !final && errors.Is(err, transform.ErrShortSrc):
			d.carry = slices.Clone(src)
		case err != nil:
			return dst[:written], &decodeError{err}
		}
		return dst[:written], nil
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
	out, err := s.enc.Bytes(p)
	if err != nil {
		return nil, ErrUnencodable
	}
	return out, nil
}
