package expect_test

import (
	"bytes"
	"context"
	"regexp"
	"testing"

	"github.com/gatework/expect"
)

func TestRelay_RedactsAcrossWithheldMatches(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, input, skip, want string
	}{
		{"line prefix", "field fixture\nnext\n", "field ", "******\nnext\n"},
		{"line suffix", "mark fixture!\n", "!", "mark ******\n"},
		{"newline", "field fixture\n next\n", "\n", "field ****** next"},
		{"secret prefix", "s3cret ok", "s3", "****** ok"},
		{"secret suffix", "s3cret ok", "cret", "****** ok"},
		{"whole secret", "s3cret ok", "s3cret", " ok"},
		{"joined secret", "s3<P>cret ok", "<P>", "****** ok"},
		{"joined line", "fi<P>eld fixture\n", "<P>", "field ******\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			src, p := pipe(t)
			if err := src.Redact("s3cret"); err != nil {
				t.Fatal(err)
			}
			if err := src.RedactPattern(regexp.MustCompile(`^field (\w+)$|^mark (\w+)!$`)); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			p.say(tt.input + "END")
			route := expect.Route{
				Source: src, Output: &out,
				Cases: []expect.Case{
					{
						Pattern: expect.Literal(tt.skip), Limit: expect.Unlimited,
						Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
							return expect.Continue, nil
						},
					},
					lit("end", "END"),
				},
			}
			if err := expect.Relay(t.Context(), []expect.Route{route}); err != nil {
				t.Fatal(err)
			}
			if got := out.String(); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRelay_RedactAfterWithheldPrefix(t *testing.T) {
	t.Parallel()
	src, p := pipe(t)
	p.say("field fixture\nnext\nEND")
	var out bytes.Buffer
	route := expect.Route{
		Source: src, Output: &out,
		Cases: []expect.Case{
			{
				Pattern: expect.Literal("field "),
				Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					return expect.Continue, src.RedactPattern(regexp.MustCompile(`^field (\w+)$`))
				},
			},
			lit("end", "END"),
		},
	}
	if err := expect.Relay(t.Context(), []expect.Route{route}); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != "******\nnext\n" {
		t.Fatalf("late line rule lost context, got %q", got)
	}
}

func TestRelay_LineRulePastReturn(t *testing.T) {
	t.Parallel()
	for _, forward := range []bool{false, true} {
		name := "withhold"
		if forward {
			name = "forward"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			src, p := pipe(t)
			if err := src.RedactPattern(regexp.MustCompile(`^field (\w+) END ok$`)); err != nil {
				t.Fatal(err)
			}
			p.say("field fixture END ok\nnext\n")
			var out bytes.Buffer
			route := expect.Route{
				Source: src, Output: &out, ForwardMatches: forward,
				Cases: []expect.Case{lit("return", " END")},
			}
			if err := expect.Relay(t.Context(), []expect.Route{route}); err != nil {
				t.Fatal(err)
			}
			want := "field " + expect.Mask
			if forward {
				want += " END"
			}
			if out.String() != want {
				t.Fatalf("got %q, want %q", out.String(), want)
			}
			r, err := src.Poll(t.Context(), []expect.Case{lit("next", "next\n")})
			if err != nil || r.Before != " ok\n" {
				t.Fatalf("lost pending suffix: %q, %v", r.Before, err)
			}
		})
	}
}
