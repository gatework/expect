package expect_test

import (
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/text/encoding/unicode"

	"github.com/gatework/expect"
)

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
