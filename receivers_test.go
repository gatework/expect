package expect_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"regexp"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

// syncBuffer is a concurrency-safe output sink.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func TestReceivers_ContinueAtEOF(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		pattern expect.Pattern
		action  expect.Action
		limit   int
	}{
		{"Expect", expect.EOF(), expect.Continue, 0},
		{"Poll", expect.Default(), expect.ContinueKeepTimer, expect.Unlimited},
		{"Background", expect.EOF(), expect.ContinueKeepTimer, expect.Unlimited},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				p.say("tail")
				synctest.Wait()
				_ = p.conn.Close()
				synctest.Wait()
				var calls int
				c := expect.Case{Pattern: tt.pattern, Limit: tt.limit}
				c.Handler = func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
					calls++
					if calls > 1 || r.Before != "tail" {
						return expect.Return, errors.New("unexpected EOF dispatch")
					}
					return tt.action, nil
				}
				r, err := runReceiver(t, tt.name, s, c)
				if !errors.Is(err, io.EOF) || calls != 1 || r.CaseIndex != -1 || r.Output != "tail" || r.Before != "" {
					t.Fatalf("calls=%d, result=%+v, err=%v", calls, r, err)
				}
				r, err = s.Poll(t.Context(), []expect.Case{{Pattern: expect.EOF()}})
				if err != nil || r.CaseIndex != 0 || r.Before != "" {
					t.Fatalf("next wait: %+v, %v", r, err)
				}
			})
		})
	}
}

func TestReceivers_CloseDuringHandler(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Expect", "Poll", "Background", "Stream"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t, expect.WithBufferLimit(1))
				p.say("!")
				synctest.Wait()
				if name == "Poll" {
					// The peer's EOF is already the first cause in Session.Err.
					_ = p.conn.Close()
					<-s.Done()
				}
				c := lit("stop", "!")
				entered := make(chan struct{})
				cause := errors.New("handler interrupted")
				c.Handler = func(ctx context.Context, _ *expect.Session, _ expect.Result) (expect.Action, error) {
					close(entered)
					<-ctx.Done()
					if name == "Stream" {
						return expect.Return, errors.Join(ctx.Err(), cause)
					}
					return expect.Return, ctx.Err()
				}
				go func() {
					<-entered
					_ = s.Close()
				}()
				_, err := runReceiver(t, name, s, c)
				if !errors.Is(err, expect.ErrClosed) || !errors.Is(err, context.Canceled) {
					t.Fatalf("interrupted handler: %v", err)
				}
				if name == "Stream" && !errors.Is(err, cause) {
					t.Fatalf("missing handler cause: %v", err)
				}
			})
		})
	}
}

func runReceiver(t *testing.T, name string, s *expect.Session, c expect.Case) (expect.Result, error) {
	t.Helper()
	cases := []expect.Case{c}
	switch name {
	case "Poll":
		return s.Poll(t.Context(), cases, expect.WithOutput())
	case "Stream":
		return s.Expect(t.Context(), nil, expect.WithStreamingFallback(c.Handler))
	case "Background":
		b, err := s.StartBackground(t.Context(), cases, expect.WithOutput())
		if err != nil {
			t.Fatal(err)
		}
		r, err := b.Wait(t.Context())
		if stopErr := b.Stop(t.Context()); !errors.Is(stopErr, err) {
			t.Errorf("Stop=%v, Wait=%v", stopErr, err)
		}
		return r, err
	default:
		return s.Expect(t.Context(), cases, expect.WithOutput())
	}
}

func TestReceivers_FailedReplyAfterEOF(t *testing.T) {
	t.Parallel()
	conn := &chunkWriter{chunkConn: newChunkConn([]byte("!")), failAt: 1}
	conn.eof = true
	s, err := expect.NewSession(conn)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	<-s.Done()
	c := lit("reply", "!")
	c.Handler = expect.ReplyThenContinue("ok")
	_, err = s.Poll(t.Context(), []expect.Case{c})
	write, ok := errors.AsType[*expect.WriteError](err)
	if !ok || write.Written != 2 || !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, expect.ErrClosed) {
		t.Fatalf("failed reply: %v", err)
	}
	if !errors.Is(s.Err(), io.EOF) || len(conn.writes) != 1 {
		t.Fatalf("session error=%v, writes=%d", s.Err(), len(conn.writes))
	}
}

func TestReceivers_CloseDuringAdmission(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"group", "relay"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				a, _ := pipe(t)
				b, _ := pipe(t)
				c, peer := pipe(t, expect.WithKeepalive(time.Minute))
				peer.hear("\n") // c holds the lease until the quiet interval expires
				g, err := expect.NewGroup(a, b, c)
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() {
					if name == "relay" {
						done <- expect.Relay(t.Context(), []expect.Route{{Source: a}, {Source: b}, {Source: c}})
						return
					}
					_, _, err := g.Expect(t.Context(), nil)
					done <- err
				}()
				synctest.Wait()
				if _, err := b.Poll(t.Context(), nil); !errors.Is(err, expect.ErrBusy) {
					t.Fatalf("second member was not acquired: %v", err)
				}
				start := time.Now()
				if err := a.Close(); err != nil {
					t.Fatal(err)
				}
				if err := <-done; !errors.Is(err, expect.ErrClosed) || time.Since(start) != 0 {
					t.Fatalf("returned %v after %v", err, time.Since(start))
				}
				if _, err := b.Poll(t.Context(), nil); !errors.Is(err, expect.ErrTimeout) {
					t.Fatalf("second member was not released: %v", err)
				}
			})
		})
	}
}

func TestForwardingReceivers_IdleTimeout(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		run  func(context.Context, *expect.Session) error
	}{
		{"interact", func(ctx context.Context, s *expect.Session) error {
			in, keys := io.Pipe()
			defer keys.Close()
			return s.Interact(ctx, in, io.Discard, expect.WithInteractMatchOptions(expect.WithIdleTimeout(time.Second)))
		}},
		{"relay", func(ctx context.Context, s *expect.Session) error {
			return expect.Relay(ctx, []expect.Route{{Source: s}}, expect.WithIdleTimeout(time.Second))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, _ := pipe(t)
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				if err := tt.run(ctx, s); !errors.Is(err, expect.ErrIdleTimeout) {
					t.Fatalf("idle receiver returned %v", err)
				}
			})
		})
	}
}

func TestReceivers_IdleTimeoutBetweenHandlers(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"expect", "relay", "interact"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, kind := range []string{"repeated timeout", "buffered match", "buffered match with EOF"} {
				t.Run(kind, func(t *testing.T) {
					t.Parallel()
					synctest.Test(t, func(t *testing.T) {
						s, p := pipe(t)
						opts := []expect.MatchOption{expect.WithIdleTimeout(10 * time.Millisecond)}
						c := expect.Case{Pattern: expect.Timeout(), Limit: expect.Unlimited}
						if kind == "repeated timeout" {
							opts = append(opts, expect.WithTimeout(time.Millisecond))
						} else {
							p.say("go#")
							synctest.Wait()
							if kind == "buffered match with EOF" {
								_ = p.conn.Close()
								synctest.Wait()
							}
							c = lit("start", "go")
						}
						c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
							time.Sleep(15 * time.Millisecond)
							return expect.ContinueKeepTimer, nil
						}
						cases := []expect.Case{c, lit("prompt", "#")}
						ctx, cancel := context.WithTimeout(t.Context(), time.Second)
						defer cancel()
						var err error
						if name == "expect" {
							_, err = s.Expect(ctx, cases, opts...)
						} else {
							err = forwardPending(ctx, s, io.Discard, cases, name == "relay", opts...)
						}
						if !errors.Is(err, expect.ErrIdleTimeout) {
							t.Fatalf("idle receiver returned %v", err)
						}
						if kind != "repeated timeout" {
							if r, err := s.Poll(t.Context(), cases[1:]); err != nil || r.Match != "#" {
								t.Fatalf("prompt not preserved: %v", err)
							}
						}
					})
				})
			}
		})
	}
}

func TestForwardingReceivers_InputDuringHandler(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"interact", "relay"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				start := lit("start", "go")
				start.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					p.say("#")
					time.Sleep(20 * time.Millisecond) // the prompt arrived before the idle deadline
					return expect.Continue, nil
				}
				p.say("go")
				var out bytes.Buffer
				cases := []expect.Case{start, lit("prompt", "#")}
				err := forwardPending(t.Context(), s, &out, cases, name == "relay", expect.WithIdleTimeout(10*time.Millisecond))
				if err != nil || out.String() != "go#" {
					t.Fatalf("forwarded %q, err=%v", out.String(), err)
				}
			})
		})
	}
}

func TestForwardingReceivers_KeepTimerExpiresBeforeNextMatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		run  func(context.Context, *expect.Session, []expect.Case) error
	}{
		{"interact", func(ctx context.Context, s *expect.Session, cases []expect.Case) error {
			in, keys := io.Pipe()
			defer keys.Close()
			return s.Interact(ctx, in, io.Discard, expect.WithInteractOutputCases(cases...),
				expect.WithInteractMatchOptions(expect.WithTimeout(time.Second)))
		}},
		{"relay", func(ctx context.Context, s *expect.Session, cases []expect.Case) error {
			return expect.Relay(ctx, []expect.Route{{Source: s, Cases: cases}}, expect.WithTimeout(time.Second))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				p.say("page#")
				synctest.Wait()
				page := lit("pager", "page")
				page.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					time.Sleep(2 * time.Second)
					return expect.ContinueKeepTimer, nil
				}
				prompt := lit("prompt", "#")
				if err := tt.run(t.Context(), s, []expect.Case{page, prompt}); !errors.Is(err, expect.ErrTimeout) {
					t.Fatalf("expired wait returned %v", err)
				}
				if r, err := s.Poll(t.Context(), []expect.Case{prompt}); err != nil || r.Match != "#" {
					t.Fatalf("remaining prompt was consumed: %v", err)
				}
			})
		})
	}
}

func TestForwardingReceivers_ShowPendingOutput(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, text, consumed, want string
		configure                  func(*expect.Session) error
	}{
		{"plain", "ready>notice\n", "ready>", "notice\n", nil},
		{"line rule", "field value\n", "field ", "******\n",
			func(s *expect.Session) error { return s.RedactPattern(regexp.MustCompile(`^field (\w+)$`)) }},
		{"literal", "abc!\n", "a", "******!\n",
			func(s *expect.Session) error { return s.Redact("abc") }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for _, relay := range []bool{false, true} {
				name := "interact"
				if relay {
					name = "relay"
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					s, p := pipe(t)
					if tt.configure != nil {
						if err := tt.configure(s); err != nil {
							t.Fatal(err)
						}
					}
					p.say(tt.text)
					if _, err := s.Expect(t.Context(), []expect.Case{lit("first", tt.consumed)}); err != nil {
						t.Fatal(err)
					}
					var out bytes.Buffer
					cases := []expect.Case{lit("end", "\n")}
					if err := forwardPending(t.Context(), s, &out, cases, relay); err != nil || out.String() != tt.want {
						t.Fatalf("output %q, want %q, err=%v", out.String(), tt.want, err)
					}
				})
			}
		})
	}
}

func forwardPending(ctx context.Context, s *expect.Session, out io.Writer, cases []expect.Case, relay bool, opts ...expect.MatchOption) error {
	if relay {
		return expect.Relay(ctx, []expect.Route{{Source: s, Output: out, Cases: cases, ForwardMatches: true}}, opts...)
	}
	in, keys := io.Pipe()
	defer keys.Close()
	return s.Interact(ctx, in, out, expect.WithInteractOutputCases(cases...), expect.WithInteractMatchOptions(opts...))
}

func TestForwardingReceivers_InputEvents(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name        string
		pattern     expect.Pattern
		limit       int
		hiddenError error
	}{
		{"EOF", expect.EOF(), 16, nil},
		{"default at EOF", expect.Default(), 16, nil},
		{"EOF after a large batch", expect.EOF(), 3, expect.ErrBufferLimit},
		{"default after a large batch", expect.Default(), 3, expect.ErrBufferLimit},
		{"full buffer", expect.FullBuffer(), 3, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for _, name := range []string{"relay", "interact", "no forwarding"} {
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					synctest.Test(t, func(t *testing.T) {
						s, p := pipe(t, expect.WithBufferLimit(tt.limit))
						if _, err := io.WriteString(p.conn, "tail"); err != nil {
							t.Fatal(err)
						}
						_ = p.conn.Close()
						synctest.Wait()
						var got []expect.Result
						c := expect.Case{Pattern: tt.pattern, Handler: func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
							got = append(got, r)
							return expect.Continue, nil
						}}
						cases := []expect.Case{lit("prefix", "tail!"), c}
						var out bytes.Buffer
						want := "tail"
						var err error
						if name == "no forwarding" {
							want = ""
							in, keys := io.Pipe()
							defer keys.Close()
							err = s.Interact(t.Context(), in, &out, expect.WithInteractOutputCases(cases...), expect.WithInteractOutputForward(false))
							if tt.hiddenError != nil {
								if !errors.Is(err, tt.hiddenError) || len(got) != 0 || out.Len() != 0 {
									t.Fatalf("err = %v, forwarded %d bytes, events %v", err, out.Len(), got)
								}
								r, err := s.Poll(t.Context(), []expect.Case{{Pattern: expect.FullBuffer()}})
								if err != nil || r.Before != "tail" {
									t.Fatalf("missing unforwarded tail: %v, %v", r, err)
								}
								return
							}
						} else {
							err = forwardPending(t.Context(), s, &out, cases, name == "relay")
						}
						if err != nil || out.String() != want || len(got) != 1 || got[0].CaseIndex != 1 || got[0].Before != "tail" {
							t.Fatalf("err = %v, forwarded %d bytes, events %v", err, out.Len(), got)
						}
						if r, err := s.Poll(t.Context(), nil); !errors.Is(err, io.EOF) || r.Before != "" {
							t.Fatalf("remaining input = %v, err = %v", r, err)
						}
					})
				})
			}
		})
	}
}

type shortOutput struct{}

func (shortOutput) Write(p []byte) (int, error) {
	return max(0, len(p)-1), nil
}

func TestForwardingReceivers_ShortWrite(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"interact", "relay"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, mode := range []string{"direct", "flush"} {
				t.Run(mode, func(t *testing.T) {
					t.Parallel()
					s, p := pipe(t)
					if mode == "flush" {
						if err := s.RedactPattern(regexp.MustCompile("field (.+)")); err != nil {
							t.Fatal(err)
						}
					}
					p.say("field fixture!")
					err := forwardPending(t.Context(), s, shortOutput{}, []expect.Case{lit("end", "!")}, name == "relay")
					if !errors.Is(err, io.ErrShortWrite) {
						t.Fatalf("short write returned %v", err)
					}
				})
			}
		})
	}
}

func TestForwardingReceivers_SetRulesBetweenMatches(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"interact", "relay"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				p.say("start!end")
				synctest.Wait()
				var matched bool
				rule := lit("new", "!")
				rule.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					matched = true
					return expect.Return, nil
				}
				start := lit("start", "start")
				start.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					return expect.Continue, s.SetRules([]expect.Case{rule}, nil)
				}
				cases := []expect.Case{start, lit("old", "end")}
				if err := forwardPending(t.Context(), s, io.Discard, cases, name == "relay"); err != nil {
					t.Fatal(err)
				}
				if !matched {
					t.Fatal("new rule did not run on remaining buffered input")
				}
				if r, err := s.Poll(t.Context(), cases[1:]); err != nil || r.Match != "end" {
					t.Fatalf("next input: %v, %v", r, err)
				}
			})
		})
	}
}

func TestForwardingReceivers_RetainedPreview(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, first, last string
		relay             bool
	}{
		{name: "interact trim", first: "aa<x>z", last: "#"},
		{name: "relay trim", first: "aa<x>z", last: "#", relay: true},
		{name: "raw terminal edit", first: "<x>z", last: "\b#"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t, expect.WithTerminalFilter(), expect.WithBufferLimit(4))
				peek := lit("preview", "<x>")
				peek.NoConsume = true
				var seen int
				peek.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					seen++
					return expect.Continue, nil
				}
				cases := []expect.Case{peek, lit("hold", "<x>zzz"), lit("end", "#")}
				done := make(chan error, 1)
				go func() { done <- forwardPending(t.Context(), s, io.Discard, cases, tt.relay) }()
				p.say(tt.first)
				synctest.Wait()
				p.say(tt.last)
				if err := <-done; err != nil || seen != 1 {
					t.Fatalf("preview seen %d times, err=%v", seen, err)
				}
			})
		})
	}
}
