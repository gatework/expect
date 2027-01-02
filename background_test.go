package expect_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

func TestBackground_PauseBetweenContinuingMatches(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		entered := make(chan struct{}, 3)
		unblock := make(chan struct{})
		defer close(unblock)
		handler := func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			entered <- struct{}{}
			<-unblock
			return expect.Continue, nil
		}
		b, err := s.StartBackground(t.Context(), []expect.Case{{Pattern: expect.Literal("x"), Handler: handler}})
		if err != nil {
			t.Fatal(err)
		}
		p.say("xxx")
		<-entered
		paused := make(chan error, 1)
		go func() { paused <- b.Pause(t.Context()) }()
		synctest.Wait()
		unblock <- struct{}{}
		synctest.Wait()
		select {
		case err := <-paused:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("pause did not run between handlers")
		}
		if r, err := s.Poll(t.Context(), []expect.Case{lit("remaining", "xx")}); err != nil || r.Match != "xx" {
			t.Fatalf("foreground did not get the pending bytes: %v", err)
		}
		if err := b.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBackground_PauseSettle(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, during string
		remaining    time.Duration
	}{
		{"unchanged", "", 750 * time.Millisecond},
		{"redrawn", "\rr2#", time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				c := expect.Case{Pattern: expect.MustCompile(`r[12]#`), Settle: time.Second}
				b, err := s.StartBackground(t.Context(), []expect.Case{c}, expect.WithTimeout(2*time.Second))
				if err != nil {
					t.Fatal(err)
				}
				p.say("r1#")
				synctest.Wait()
				time.Sleep(250 * time.Millisecond)
				if err := b.Pause(t.Context()); err != nil {
					t.Fatal(err)
				}
				if tc.during != "" {
					p.say(tc.during)
					synctest.Wait()
				}
				time.Sleep(3 * time.Second)
				start := time.Now()
				if err := b.Resume(t.Context()); err != nil {
					t.Fatal(err)
				}
				r, err := b.Wait(t.Context())
				if elapsed := time.Since(start); err != nil || elapsed != tc.remaining || r.Before+r.Match != "r1#"+tc.during {
					t.Fatalf("after resume: %v, %v, elapsed %v", r, err, elapsed)
				}
			})
		})
	}
}

func TestBackground_PauseResume(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		var notices []string
		var mu sync.Mutex
		b, err := s.StartBackground(t.Context(), []expect.Case{
			{Name: "log", Pattern: expect.MustCompile(`%LINK-\S+`), Limit: expect.Unlimited, Handler: func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
				mu.Lock()
				notices = append(notices, r.Match)
				mu.Unlock()
				return expect.Continue, nil
			}},
			lit("bye", "bye"),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Expect(t.Context(), []expect.Case{lit("x", "x")}); !errors.Is(err, expect.ErrBusy) {
			t.Fatalf("foreground while background runs: %v", err)
		}
		p.say("%LINK-UP\n")
		synctest.Wait()
		if !func() bool { mu.Lock(); defer mu.Unlock(); return len(notices) == 1 }() {
			t.Fatal("condition not reached")
		}
		if err := b.Pause(t.Context()); err != nil {
			t.Fatal(err)
		}
		p.say("router#")
		if _, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "router#")}, expect.WithTimeout(time.Second)); err != nil {
			t.Fatalf("foreground while paused: %v", err)
		}
		if err := b.Resume(t.Context()); err != nil {
			t.Fatal(err)
		}
		p.say("%LINK-DOWN bye")
		r, err := b.Wait(t.Context())
		if err != nil || r.Name != "bye" {
			t.Fatalf("wait %+v %v", r, err)
		}
		mu.Lock()
		defer mu.Unlock()
		if strings.Join(notices, ",") != "%LINK-UP,%LINK-DOWN" {
			t.Fatalf("notices %v", notices)
		}
	})
}

func TestBackground_QueuedControlsRespectDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, peer := pipe(t)
		release := make(chan struct{})
		entered := make(chan struct{})
		b, err := s.StartBackground(t.Context(), []expect.Case{{
			Pattern: expect.Literal("hold"),
			Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
				close(entered)
				<-release
				return expect.Continue, nil
			},
		}})
		if err != nil {
			t.Fatal(err)
		}
		peer.say("hold")
		<-entered
		paused := make(chan error, 1)
		go func() { paused <- b.Pause(t.Context()) }()
		synctest.Wait()
		for _, control := range []func(context.Context) error{b.Pause, b.Resume} {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			err := control(ctx)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("queued control = %v", err)
			}
		}
		close(release)
		if err := <-paused; err != nil {
			t.Fatal(err)
		}
		if err := b.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBackground_StopDuringResume(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, peer := pipe(t, expect.WithKeepalive(time.Minute))
		b, err := s.StartBackground(t.Context(), []expect.Case{lit("prompt", "#")})
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Pause(t.Context()); err != nil {
			t.Fatal(err)
		}
		peer.hear("\n")
		short, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if err := b.Resume(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Resume deadline: %v", err)
		}
		resumed := make(chan error, 1)
		go func() { resumed <- b.Resume(t.Context()) }()
		synctest.Wait()
		select {
		case err := <-resumed:
			t.Fatalf("Resume returned during keepalive: %v", err)
		default:
		}
		start := time.Now()
		if err := b.Stop(t.Context()); err != nil || time.Since(start) != 0 {
			t.Fatalf("Stop ended in %v with %v", time.Since(start), err)
		}
		if err := <-resumed; !errors.Is(err, expect.ErrClosed) {
			t.Fatalf("Resume after Stop: %v", err)
		}
	})
}

func TestBackground_Stop(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	b, err := s.StartBackground(t.Context(), []expect.Case{lit("never", "never")})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Pause(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := b.Stop(t.Context()); err != nil {
		t.Fatalf("stop while paused: %v", err)
	}
	if _, err := s.Poll(t.Context(), []expect.Case{lit("x", "x")}); !errors.Is(err, expect.ErrTimeout) {
		t.Fatalf("input not released: %v", err)
	}
}

func TestBackground_Panic(t *testing.T) {
	t.Parallel()
	for _, kind := range []expect.CallbackFailure{expect.CallbackPanicked, expect.CallbackExited} {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			s, p := pipe(t)
			c := lit("fail", "boom")
			c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
				if kind == expect.CallbackExited {
					runtime.Goexit()
				}
				panic("device said boom")
			}
			b, err := s.StartBackground(t.Context(), []expect.Case{c}, expect.WithOutput())
			if err != nil {
				t.Fatal(err)
			}
			p.say("boomtail")
			r, err := b.Wait(t.Context())
			if ce, ok := errors.AsType[*expect.CallbackError](err); !ok || ce.Kind != kind {
				t.Fatalf("err = %v", err)
			}
			if r.Session != s.ID() || r.CaseIndex != -1 || r.RuleIndex != -1 || r.Before != "tail" || r.Output != "boom" {
				t.Fatalf("failure result %+v, before=%q output=%q", r, r.Before, r.Output)
			}
			if _, err := s.Poll(t.Context(), []expect.Case{lit("tail", "tail")}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBackground_WaitDetachedCaptures(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	c := expect.Case{Pattern: expect.MustCompile(`(?P<host>\w+)#`)}
	b, err := s.StartBackground(t.Context(), []expect.Case{c})
	if err != nil {
		t.Fatal(err)
	}
	p.say("r1#")
	for range 2 {
		r, err := b.Wait(t.Context())
		host, ok := r.Capture("host")
		if err != nil || !ok || host.Text != "r1" {
			t.Fatalf("host=%q err=%v", host.Text, err)
		}
		r.Captures[0].Text = "changed"
	}
}

func TestBackground_ResumeAfterForegroundConsumption(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		b, err := s.StartBackground(t.Context(), []expect.Case{lit("ready", "ready")})
		if err != nil {
			t.Fatal(err)
		}
		p.say("long stale input#")
		synctest.Wait()
		if err := b.Pause(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Poll(t.Context(), []expect.Case{lit("prompt", "#")}); err != nil {
			t.Fatal(err)
		}
		p.say("ready")
		synctest.Wait()
		if err := b.Resume(t.Context()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if r, err := b.Wait(ctx); err != nil || r.Match != "ready" {
			t.Fatalf("resume: %+v %v", r, err)
		}
	})
}

func TestBackground_StopDuringReply(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, received string }{
		{name: "blocked"},
		{name: "partial", received: "o"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				c := lit("reply", "!")
				c.Handler = expect.ReplyThenContinue("ok")
				b, err := s.StartBackground(t.Context(), []expect.Case{c})
				if err != nil {
					t.Fatal(err)
				}
				p.say("!")
				p.hear(tt.received)
				synctest.Wait() // the rest of the reply is still blocked
				err = b.Stop(t.Context())
				write, ok := errors.AsType[*expect.WriteError](err)
				if !ok || write.Written != len(tt.received) || !errors.Is(err, context.Canceled) || errors.Is(err, expect.ErrClosed) {
					t.Fatalf("Stop returned %v, session error = %v", err, s.Err())
				}
				if _, err := b.Wait(t.Context()); !errors.Is(err, write) || !errors.Is(s.Err(), write) {
					t.Fatalf("Wait returned %v, session error = %v", err, s.Err())
				}
			})
		})
	}
}

func TestBackground_ControlsAfterStop(t *testing.T) {
	t.Parallel()
	for _, initial := range []string{"active", "paused"} {
		t.Run(initial, func(t *testing.T) {
			t.Parallel()
			s, _ := pipe(t)
			b, err := s.StartBackground(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if initial == "paused" {
				if err := b.Pause(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if err := b.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := b.Resume(t.Context()); !errors.Is(err, expect.ErrClosed) {
				t.Errorf("Resume after Stop = %v", err)
			}
			if err := b.Pause(t.Context()); !errors.Is(err, expect.ErrClosed) {
				t.Errorf("Pause after Stop = %v", err)
			}
		})
	}
}
