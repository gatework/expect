package expect_test

import (
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/unicode"
	"golang.org/x/text/transform"

	"github.com/gatework/expect"
)

type deviceCharset struct {
	encoder *encoding.Encoder
	decoder *encoding.Decoder
}

func (c deviceCharset) NewEncoder() *encoding.Encoder { return c.encoder }
func (c deviceCharset) NewDecoder() *encoding.Decoder { return c.decoder }

func TestNewSession_InvalidCharset(t *testing.T) {
	t.Parallel()
	var nilTransformer *partialEncoder
	for _, c := range []deviceCharset{
		{nil, encoding.Nop.NewDecoder()},
		{encoding.Nop.NewEncoder(), nil},
		{&encoding.Encoder{}, encoding.Nop.NewDecoder()},
		{encoding.Nop.NewEncoder(), &encoding.Decoder{}},
		{encoding.Nop.NewEncoder(), &encoding.Decoder{Transformer: nilTransformer}},
	} {
		conn := newChunkConn(nil)
		s, err := expect.NewSession(conn, expect.WithCharset(c))
		if s != nil {
			_ = s.Close()
			t.Fatal("accepted an incomplete charset")
		}
		if _, ok := errors.AsType[*expect.ConfigError](err); !ok {
			t.Fatalf("invalid charset: %v", err)
		}
		select {
		case <-conn.closed:
			t.Fatal("invalid charset took ownership of the transport")
		default:
			_ = conn.Close()
		}
	}
}

type partialEncoder struct{ transform.NopResetter }

func (partialEncoder) Transform(dst, src []byte, _ bool) (int, int, error) {
	// A faulty codec signals success without consuming the entire command.
	n := copy(dst, src[:1])
	return n, n, nil
}

func TestSession_IncompleteEncoding(t *testing.T) {
	t.Parallel()
	enc := deviceCharset{&encoding.Encoder{Transformer: partialEncoder{}}, encoding.Nop.NewDecoder()}
	c := &chunkWriter{chunkConn: newChunkConn(nil)}
	s, err := expect.NewSession(c, expect.WithCharset(enc))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if n, err := s.Send(t.Context(), "command"); n != 0 || !errors.Is(err, expect.ErrUnencodable) || len(c.writes) != 0 {
		t.Fatalf("partial command sent: n=%d, err=%v, writes=%d", n, err, len(c.writes))
	}
}

func TestWithCharset_DecodeFailure(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, data string
		eof        bool
	}{
		{"missing marker", "X\x00", false},
		{"incomplete marker at EOF", "\xff", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				enc := unicode.UTF16(unicode.LittleEndian, unicode.ExpectBOM)
				s, p := pipe(t, expect.WithCharset(enc))
				if _, err := io.WriteString(p.conn, tt.data); err != nil {
					t.Fatal(err)
				}
				if tt.eof {
					_ = p.conn.Close()
				}
				_, err := s.Expect(t.Context(), []expect.Case{{Pattern: expect.EOF()}}, expect.WithTimeout(time.Second))
				if !errors.Is(err, unicode.ErrMissingBOM) || !errors.Is(s.Err(), unicode.ErrMissingBOM) {
					t.Fatalf("Expect error = %v, session error = %v", err, s.Err())
				}
				if errors.Is(err, io.EOF) || errors.Is(s.Err(), io.EOF) {
					t.Fatal("decoder failure also reported clean EOF")
				}
			})
		})
	}
}
