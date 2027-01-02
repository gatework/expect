package expect_test

import (
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

func TestReceivers_SimultaneousDeadlines(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Expect", "Relay", "Interact", "Exchange"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				opts := []expect.MatchOption{expect.WithIdleTimeout(time.Second), expect.WithTimeout(time.Second)}
				cases := []expect.Case{{Pattern: expect.Timeout()}, lit("prompt", "#")}
				var err error
				start := time.Now()
				switch name {
				case "Expect":
					_, err = s.Expect(t.Context(), cases, opts...)
				case "Exchange":
					go func() {
						p.hear("show\n")
						p.say("ok#")
					}()
					opts = append(opts, expect.WithEchoWait(time.Second))
					var r expect.Result
					r, err = s.Exchange(t.Context(), "show", cases, opts...)
					if !r.Sent || r.Before != "ok#" || !errors.Is(err, expect.ErrNoEcho) {
						t.Fatalf("idle echo wait accepted a response: %v, %v", r, err)
					}
					if r, err := s.Poll(t.Context(), cases); err != nil || r.Match != "#" {
						t.Fatalf("response lost: %v, %v", r, err)
					}
				default:
					err = forwardPending(t.Context(), s, io.Discard, cases, name == "Relay", opts...)
				}
				if !errors.Is(err, expect.ErrIdleTimeout) || time.Since(start) != time.Second {
					t.Fatalf("elapsed %v, err %v", time.Since(start), err)
				}
			})
		})
	}
}

func TestSettle_CarriageReturn(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, input, want string
		pattern           expect.Pattern
	}{
		{"overwritten", "r1#\rworking", "", expect.Literal("r1#")},
		{"empty redraw", "r1#\r", "", expect.Literal("r1#")},
		{"last prompt", "r1#\rr2#", "r2#", expect.MustCompile(`r[12]#`)},
		{"anchored", "r1#\rr2#", "r2#", expect.MustCompile(`^r[12]#$`)},
		{"mixed", "first\r\nr1#\rr2#", "r2#", expect.Line("r2#")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t, expect.WithTerminalFilter())
				p.say(tc.input)
				synctest.Wait()
				c := expect.Case{Pattern: tc.pattern, Settle: time.Millisecond}
				r, err := s.Expect(t.Context(), []expect.Case{c}, expect.WithTimeout(3*time.Millisecond))
				if tc.want == "" {
					if !errors.Is(err, expect.ErrTimeout) || r.Before != tc.input {
						t.Fatalf("overwritten prompt consumed input: %v, %v", r, err)
					}
					return
				}
				if err != nil || r.Match != tc.want || r.Before+r.Match != tc.input {
					t.Fatalf("final prompt: %v, %v", r, err)
				}
			})
		})
	}
}
