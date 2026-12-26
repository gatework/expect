package expect

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"golang.org/x/text/encoding/japanese"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/transform"
)

func TestStreamDecoder_CompactSparseOutput(t *testing.T) {
	t.Parallel()
	// Repeated ISO-2022-JP shifts produce no text. A one-byte inbox
	// entry must not retain the full decoding scratch space.
	d := newStreamDecoder(japanese.ISO2022JP)
	src := append(bytes.Repeat([]byte("\x1b(B"), (readSize-1)/3), 'x')
	got, err := d.decode(src, false)
	if err != nil || string(got) != "x" || cap(got) > 16 {
		t.Fatalf("decoded %d bytes with capacity %d, err %v", len(got), cap(got), err)
	}
}

type faultyDecoder struct {
	transform.NopResetter
	dst, src int
	err      error
}

func (d faultyDecoder) Transform(dst, _ []byte, _ bool) (int, int, error) {
	if len(dst) > readAhead {
		return 0, 0, errors.New("unbounded decoder growth")
	}
	return d.dst, d.src, d.err
}

func TestStreamDecoder_InvalidCounts(t *testing.T) {
	t.Parallel()
	cause := errors.New("private decoder error")
	for _, codec := range []faultyDecoder{
		{dst: -1, err: cause},
		{dst: 100, err: transform.ErrShortDst},
		{src: -1, err: transform.ErrShortSrc},
		{src: 100, err: cause},
		{src: 1}, // success despite an unconsumed suffix
	} {
		d := &streamDecoder{t: codec}
		got, err := d.decode([]byte("in"), false)
		if len(got) != 0 || !errors.Is(err, errTransformCount) || strings.Contains(err.Error(), "private") {
			t.Fatalf("invalid decoder result accepted or exposed: %d bytes, %v", len(got), err)
		}
		if codec.err != nil && !errors.Is(err, codec.err) {
			t.Fatal("lost decoder cause")
		}
	}
}

func TestStreamDecoder_Limits(t *testing.T) {
	t.Parallel()
	dst := &streamDecoder{t: faultyDecoder{err: transform.ErrShortDst}}
	if _, err := dst.decode([]byte("x"), false); !errors.Is(err, transform.ErrShortDst) {
		t.Fatalf("output limit: %v", err)
	}
	src := &streamDecoder{t: faultyDecoder{err: transform.ErrShortSrc}}
	if _, err := src.decode(make([]byte, readSize), false); err != nil {
		t.Fatalf("one read of carry: %v", err)
	}
	if _, err := src.decode([]byte("x"), false); !errors.Is(err, transform.ErrShortSrc) {
		t.Fatalf("carry limit: %v", err)
	}
}

type expandingDecoder struct {
	transform.NopResetter
	previous int
}

func (d *expandingDecoder) Transform(dst, src []byte, _ bool) (int, int, error) {
	const expanded = "expanded text"
	if len(dst) <= d.previous {
		return 0, 0, errors.New("retried with no extra room")
	}
	if len(dst) < len(expanded) {
		d.previous = len(dst)
		return 0, 0, transform.ErrShortDst
	}
	return copy(dst, expanded), len(src), nil
}

func TestStreamDecoder_GrowBeforeFirstRune(t *testing.T) {
	t.Parallel()
	d := &streamDecoder{t: &expandingDecoder{}}
	if got, err := d.decode([]byte("x"), true); err != nil || string(got) != "expanded text" {
		t.Fatalf("decoder produced %d bytes, err = %v", len(got), err)
	}
}

type rejectingDecoder struct {
	transform.NopResetter
	err error
}

func (d rejectingDecoder) Transform(dst, src []byte, _ bool) (int, int, error) {
	n := copy(dst, src[:2])
	return n, n, d.err
}

func TestSession_DecodePartialFailure(t *testing.T) {
	t.Parallel()
	cause := errors.New("unexpected input: private")
	readErr := errors.New("transport failed")
	s := &Session{dec: &streamDecoder{t: rejectingDecoder{err: cause}}}
	got, err := s.decodeInput([]byte("okprivate"), readErr)
	if string(got) != "ok" || !errors.Is(err, cause) || !errors.Is(err, readErr) || strings.Contains(err.Error(), "private") {
		t.Fatal("decoder lost the prefix or cause, or exposed input")
	}
}

// FuzzCharsetChunks checks that decoding GB18030 split anywhere gives the
// same UTF-8 as decoding it whole.
func FuzzCharsetChunks(f *testing.F) {
	enc := simplifiedchinese.GB18030
	seed, _ := enc.NewEncoder().Bytes([]byte("确认清除接口配置吗？[Y/N]: 😀 ok"))
	f.Add(seed, uint8(1))
	f.Add([]byte{0x81, 0x30, 0x81}, uint8(2))
	f.Fuzz(func(t *testing.T, data []byte, step uint8) {
		want, err := enc.NewDecoder().Bytes(data)
		if err != nil {
			t.Fatal(err)
		}
		d := newStreamDecoder(enc)
		var got []byte
		n := int(step)%5 + 1
		for at := 0; at < len(data); at += n {
			end := min(at+n, len(data))
			p, err := d.decode(data[at:end], false)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, p...)
		}
		tail, err := d.decode(nil, true)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, tail...)
		if !bytes.Equal(got, want) {
			t.Fatalf("split %d: %q, whole %q", n, got, want)
		}
	})
}
