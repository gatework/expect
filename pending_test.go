package expect_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

func TestPendingLimitExchange(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, input, retained string
		missingEcho           bool
	}{
		{"no echo", "abcde", "abcde", true},
		{"late echo", "abcgo", "abcgo", true},
		{"no prompt", "go" + strings.Repeat("x", 8192), strings.Repeat("x", 8192), false},
		{"late prompt", "goabcd#", "abcd#", false},
		{"invisible bytes", "go\x1b[0m#", "#", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, p := pipe(t, expect.WithTerminalFilter())
			go func() {
				p.hear("go\n")
				p.say(tt.input)
			}()
			r, err := s.Exchange(t.Context(), "go", []expect.Case{lit("prompt", "#")},
				expect.WithEchoWait(time.Second), expect.WithPendingLimit(4), expect.WithTimeout(time.Second))
			if !errors.Is(err, expect.ErrBufferLimit) || errors.Is(err, expect.ErrNoEcho) != tt.missingEcho {
				t.Fatalf("unexpected overflow: %v", err)
			}
			if !r.Sent || r.Written != 3 || r.Before != "" || r.Output != "" || s.Stats().Limits != 1 {
				t.Fatalf("failed exchange retained oversized data or lost write state: %v %+v", r, s.Stats())
			}
			next, err := s.Expect(t.Context(), []expect.Case{lit("recover", tt.retained)}, expect.WithTimeout(time.Second))
			if err != nil || next.Match != tt.retained {
				t.Fatalf("unread input was lost: %v, %v", next, err)
			}
		})
	}
}

func TestPendingLimitReadAhead(t *testing.T) {
	t.Parallel()
	s, p := pipe(t, expect.WithBufferLimit(4))
	if _, err := s.Poll(t.Context(), nil, expect.WithPendingLimit(-1)); err == nil {
		t.Fatal("negative limit accepted")
	}
	go func() {
		p.hear("go\n")
		p.say("goab#next#")
	}()
	r, err := s.Exchange(t.Context(), "go", []expect.Case{lit("prompt", "#")},
		expect.WithEcho(), expect.WithPendingLimit(3), expect.WithTimeout(time.Second))
	if err != nil || r.Output != "ab#" {
		t.Fatalf("echo and response did not fit individually: %v, %v", r, err)
	}
	if _, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithPendingLimit(100)); !errors.Is(err, expect.ErrBufferLimit) {
		t.Fatalf("session limit was expanded: %v", err)
	}
	if next, err := s.Poll(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithPendingLimit(0)); err != nil || next.Before != "next" {
		t.Fatalf("default match policy changed: %v, %v", next, err)
	}
}

func TestWaitStats(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var polls []expect.Event
		s, p := pipe(t, expect.WithObserver(func(ev expect.Event) {
			if ev.Op == expect.OpPoll {
				polls = append(polls, ev)
			}
		}))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := s.Expect(ctx, nil)
			done <- err
		}()
		synctest.Wait()
		if _, err := s.Poll(t.Context(), nil); !errors.Is(err, expect.ErrBusy) {
			t.Fatalf("busy: %v", err)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel: %v", err)
		}
		if _, err := s.Poll(t.Context(), nil); !errors.Is(err, expect.ErrTimeout) {
			t.Fatalf("empty poll: %v", err)
		}
		p.say("ok")
		synctest.Wait()
		c := lit("match", "ok")
		c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			return expect.Return, expect.ErrTimeout
		}
		if _, err := s.Poll(t.Context(), []expect.Case{c}); !errors.Is(err, expect.ErrTimeout) {
			t.Fatalf("handler error: %v", err)
		}
		if _, err := s.Expect(t.Context(), nil, expect.WithTimeout(time.Second)); !errors.Is(err, expect.ErrTimeout) {
			t.Fatalf("timer: %v", err)
		}
		if len(polls) != 2 || !polls[0].PollMiss || polls[0].Err != expect.ClassNone || polls[1].PollMiss || polls[1].Err != expect.ClassTimeout {
			t.Fatalf("poll events: %+v", polls)
		}
		st := s.Stats()
		if st.Waits != 4 || st.Failures != 3 || st.PollMisses != 1 || st.Timeouts != 2 || st.Busy != 1 || st.Cancellations != 1 {
			t.Fatalf("stats: %+v", st)
		}
	})
}
