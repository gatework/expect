package expect

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/transform"
)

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
