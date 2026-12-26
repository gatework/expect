package expecttest_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gatework/expect"
	"github.com/gatework/expect/expecttest"
)

// Concurrent sessions share patterns, never a cursor, pending bytes,
// case limits or redaction state. Replay each conversation in memory
// against the same exchange sequence to check both stream directions.
func TestReplay_ConcurrentSessions(t *testing.T) {
	t.Parallel()
	cases := []expect.Case{
		{Name: "page", Pattern: expect.Literal("--More--"), Limit: 1, Omit: true, Handler: expect.ReplyThenContinue(" ")},
		{Name: "prompt", Pattern: expect.MustCompile(`(?m)^ready#$`), Omit: true},
	}
	const rounds = 32
	for id := range 8 {
		t.Run(fmt.Sprintf("session-%d", id), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := fmt.Sprintf("fixture-%d", id)
			var steps []expecttest.Step
			for i := range rounds {
				steps = append(steps, expecttest.Hear(fmt.Sprintf("read %d\n", i)),
					expecttest.Say("token=fix"), expecttest.Say(token[3:]+"\r\n--Mo"),
					expecttest.Say("re--"), expecttest.Hear(" "),
					expecttest.Say(fmt.Sprintf("session=%d row=%d\r\n\x1b[3", id, i)), expecttest.Say("2mready#\x1b[0m"))
			}
			run := func(s *expect.Session, wantToken string) {
				t.Helper()
				for i := range rounds {
					cmd := fmt.Sprintf("read %d", i)
					r, err := s.Exchange(ctx, cmd, cases)
					want := fmt.Sprintf("token=%s\r\nsession=%d row=%d\r\n", wantToken, id, i)
					if err != nil || !r.Sent || r.Written != len(cmd)+1 || r.Match != "ready#" || r.Output != want {
						t.Fatalf("exchange %d: sent=%t bytes=%d output length=%d err=%v", i, r.Sent, r.Written, len(r.Output), err)
					}
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			}
			var tap scriptTap
			s, _ := expecttest.Pipe(t, steps, expect.WithTerminalFilter(), expect.WithTap(&tap))
			if err := s.Redact(token); err != nil {
				t.Fatal(err)
			}
			run(s, token)
			run(tap.replay(t, expect.WithTerminalFilter()), expect.Mask)
		})
	}
}
