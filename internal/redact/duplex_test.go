package redact

import (
	"bytes"
	"errors"
	"regexp"
	"strings"
	"testing"
)

func TestDuplex_Interleaved(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		turns []string // alternating directions
		want  string
	}{
		{"partial lines", []string{"prompt", "answer\n", "!\n"}, "<prompt>answer\n<!\n"},
		{"literal across a reply", []string{"s3", "ok\n", "cret!\n"}, "<******>ok\n<!\n"},
		{"line across a reply", []string{"field val", "ok\n", "ue\n"}, "<field ******>ok\n<\n"},
		{"both partial at close", []string{"x", "field ", "y", "xyz"}, "<x>field <y>******"},
		{"secret prefix at close", []string{"a", "ok", "b"}, "<******>ok"},
		{"overlap", []string{"abc", "field x\n", "d!\n"}, "<******>field ******\n<!\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rx := filter(t, "s3cret", "abc", "bcd")
			rx.AddRule(regexp.MustCompile(`^field (\w+)$`))
			tx := rx.Clone()
			var d Duplex
			var out strings.Builder
			emit := func(f *Filter, p []byte) error {
				if f == rx {
					out.WriteByte('<')
				} else {
					out.WriteByte('>')
				}
				out.Write(p)
				return nil
			}
			for i, turn := range tt.turns {
				f := []*Filter{rx, tx}[i%2]
				for _, b := range []byte(turn) {
					if err := d.Append(f, []byte{b}, emit); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := d.Finish(emit); err != nil {
				t.Fatal(err)
			}
			if out.String() != tt.want {
				t.Fatalf("got %q, want %q", out.String(), tt.want)
			}
		})
	}
}

func TestDuplex_BoundedLookahead(t *testing.T) {
	t.Parallel()
	for _, lines := range []bool{false, true} {
		name := "literal prefix"
		if lines {
			name = "partial line"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rx := filter(t, "s3cret")
			if lines {
				rx.AddRule(regexp.MustCompile(`^field (\w+)$`))
			}
			tx := rx.Clone()
			var d Duplex
			var got strings.Builder
			sent := 0
			emit := func(f *Filter, p []byte) error {
				if f == rx {
					got.Write(p)
				} else {
					sent += len(p)
				}
				return nil
			}
			if err := d.Append(rx, []byte("field s3"), emit); err != nil {
				t.Fatal(err)
			}
			body := bytes.Repeat([]byte("ok!\n"), maxLine)
			if err := d.Append(tx, body, emit); err != nil {
				t.Fatal(err)
			}
			if sent != len(body) || d.pending > maxPending {
				t.Fatalf("delivered %d/%d, retained %d", sent, len(body), d.pending)
			}
			if err := d.Append(rx, []byte("cret!\nok\n"), emit); err != nil {
				t.Fatal(err)
			}
			if err := d.Finish(emit); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(got.String(), Mask) || strings.Contains(got.String(), "cret") || !strings.HasSuffix(got.String(), "\nok\n") {
				t.Fatal("forced mask leaked a continuation or affected the next line")
			}
		})
	}
}

func TestDuplex_FailedTurn(t *testing.T) {
	t.Parallel()
	rx := filter(t, "test")
	tx := rx.Clone()
	var d Duplex
	failure := errors.New("write failed")
	calls := 0
	emit := func(f *Filter, p []byte) error {
		calls++
		return failure
	}
	if err := d.Append(rx, []byte("te"), emit); err != nil {
		t.Fatal(err)
	}
	if err := d.Append(tx, []byte("answer"), emit); err != nil {
		t.Fatal(err)
	}
	if err := d.Append(rx, []byte("st."), emit); !errors.Is(err, failure) || calls != 1 {
		t.Fatalf("emit called %d times, error = %v", calls, err)
	}
}

func TestDuplex_TurnLimit(t *testing.T) {
	t.Parallel()
	rx := New("")
	rx.AddRule(regexp.MustCompile(`^field (.+)$`))
	filters := []*Filter{rx, rx.Clone()}
	var d Duplex
	var output [2]strings.Builder
	emit := func(f *Filter, p []byte) error {
		i := 0
		if f != rx {
			i = 1
		}
		output[i].Write(p)
		return nil
	}
	for i := range 2 * maxTurns {
		if err := d.Append(filters[i%2], []byte("x"), emit); err != nil {
			t.Fatal(err)
		}
		if len(d.turns) > maxTurns {
			t.Fatalf("retained %d turns", len(d.turns))
		}
	}
	for _, f := range filters {
		if err := d.Append(f, []byte("tail\nok\n"), emit); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Finish(emit); err != nil {
		t.Fatal(err)
	}
	for i := range output {
		if output[i].String() != Mask+"\nok\n" {
			t.Fatalf("direction %d: forced mask did not end at the newline", i)
		}
	}
}

// FuzzDuplex compares both directions with independent whole-stream
// filters. Stay below the bounds that trigger conservative masking.
func FuzzDuplex(f *testing.F) {
	f.Add("field value\nnext!", "s3cret\n", uint8(1))
	f.Add("abcd!", "s3cre", uint8(0))
	f.Add("login: ", "field abc\r\n", uint8(7))
	rule := regexp.MustCompile(`^field (\w+)$`)
	f.Fuzz(func(t *testing.T, input, reply string, step uint8) {
		length := max(len(input), len(reply))
		if length > maxLine {
			t.Skip()
		}
		rx := filter(t, "s3cret", "abc", "bcd", "e\nnext")
		if step%2 != 0 {
			rx.AddRule(rule)
		}
		filters := []*Filter{rx, rx.Clone()}
		data := []string{input, reply}
		var got [2]strings.Builder
		emit := func(current *Filter, p []byte) error {
			i := 0
			if current != rx {
				i = 1
			}
			got[i].Write(p)
			return nil
		}
		var d Duplex
		const rounds = maxTurns / 2
		stride := max(int(step)%7+1, (length+rounds-1)/rounds)
		for start := 0; start < length; start += stride {
			for i, text := range data {
				if start >= len(text) {
					continue
				}
				if err := d.Append(filters[i], []byte(text[start:min(len(text), start+stride)]), emit); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := d.Finish(emit); err != nil {
			t.Fatal(err)
		}
		for i, text := range data {
			if got[i].String() != stream(rx.Clone(), text) {
				t.Fatalf("direction %d differs from independent redaction", i)
			}
		}
	})
}
