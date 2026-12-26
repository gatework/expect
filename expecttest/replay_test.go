package expecttest_test

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gatework/expect"
	"github.com/gatework/expect/expecttest"
)

// scriptTap turns a session's redacted dialogue into an in-memory script.
// Group consecutive sends so a mask and its delimiter stay in one step.
type scriptTap struct {
	steps []expecttest.Step
	sent  strings.Builder
}

func (tap *scriptTap) Sent(p []byte) error {
	tap.sent.Write(p)
	return nil
}

func (tap *scriptTap) Received(p []byte) error {
	tap.flush()
	tap.steps = append(tap.steps, expecttest.Say(string(p)))
	return nil
}

func (tap *scriptTap) flush() {
	if tap.sent.Len() > 0 {
		tap.steps = append(tap.steps, expecttest.HearMasked(tap.sent.String()))
		tap.sent.Reset()
	}
}

// replay starts after the original session has closed and flushed its tap.
func (tap *scriptTap) replay(t *testing.T, opts ...expect.SessionOption) *expect.Session {
	t.Helper()
	tap.flush()
	s, _ := expecttest.Pipe(t, tap.steps, opts...)
	return s
}

// automate is the code under test: log in, then read a paged command.
func automate(ctx context.Context, s *expect.Session, password string) (string, error) {
	if err := s.Redact(password); err != nil {
		return "", err
	}
	prompt := expect.Case{Name: "prompt", Pattern: expect.Literal("r1#"), Omit: true}
	if _, err := s.Expect(ctx, []expect.Case{
		{Name: "user", Pattern: expect.Literal("Username:"), Handler: expect.ReplyLineThenContinue("admin")},
		{Name: "password", Pattern: expect.Literal("Password:"), Handler: expect.ReplyLineThenContinue(password)},
		prompt,
	}); err != nil {
		return "", err
	}
	r, err := s.Exchange(ctx, "show clock", []expect.Case{
		{Name: "more", Pattern: expect.Literal(" --More-- "), Omit: true, Handler: expect.ReplyThenContinue(" ")},
		prompt,
	})
	return r.Output, err
}

func TestReplay(t *testing.T) {
	t.Parallel()
	var tap scriptTap
	s, _ := expecttest.Pipe(t, []expecttest.Step{
		expecttest.Say("Username: "), expecttest.Hear("admin\n"),
		expecttest.Say("Password: "), expecttest.Hear("s3cret\n"),
		expecttest.Say("\r\nr1#"), expecttest.Hear("show clock\n"),
		expecttest.Say("show clock\r\n10:00 --More-- "), expecttest.Hear(" "),
		expecttest.Say("CST\r\nr1#"),
	}, expect.WithTap(&tap))
	want, err := automate(t.Context(), s, "s3cret")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := automate(t.Context(), tap.replay(t), "changed")
	if err != nil {
		t.Fatal(err)
	}
	if got != want || got != "show clock\r\n10:00CST\r\n" {
		t.Fatalf("original output length %d, replayed %d", len(want), len(got))
	}
}

// Both streams can be waiting for a line ending at the same time. An
// answer must never appear before the prompt that caused it.
func TestReplay_InterleavedRedaction(t *testing.T) {
	t.Parallel()
	var tap scriptTap
	steps := []expecttest.Step{
		expecttest.Hear("start\n"), expecttest.Say("Password: "),
		expecttest.Hear("s3cret\n"), expecttest.Say("\r\npage --More--"),
		expecttest.Hear(" "), expecttest.Say(" continued\r\nrouter#"),
	}
	run := func(t *testing.T, s *expect.Session, password string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if _, err := s.SendLine(ctx, "start"); err != nil {
			t.Fatal(err)
		}
		r, err := s.Expect(ctx, []expect.Case{
			{Pattern: expect.Literal("Password: "), Handler: expect.ReplyLineThenContinue(password)},
			{Pattern: expect.Literal("--More--"), Handler: expect.ReplyThenContinue(" ")},
			{Pattern: expect.Literal("router#")},
		}, expect.WithOutput())
		if err != nil || r.Output != "Password: \r\npage --More-- continued\r\nrouter#" {
			t.Fatalf("dialogue failed after %d output bytes: %v", len(r.Output), err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	s, _ := expecttest.Pipe(t, steps, expect.WithTap(&tap))
	if err := s.RedactPattern(regexp.MustCompile(`^(s3cret)$`)); err != nil {
		t.Fatal(err)
	}
	run(t, s, "s3cret")
	// The script must accept a different password in the masked turn.
	run(t, tap.replay(t), "changed")
}
