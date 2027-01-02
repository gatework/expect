package expect_test

import (
	"context"
	"errors"
	"io"
	"math"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

func TestSession_ExpectReply(t *testing.T) {
	t.Parallel()
	s, p := pipe(t, expect.WithLineEnding("\r"))
	p.say("Username: ")
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.hear("admin\r")
		p.say("Password: ")
		p.hear("secret\r")
		p.say("\r\nrouter#")
	}()
	r, err := s.Expect(t.Context(), []expect.Case{
		{Name: "user", Pattern: expect.Literal("Username:"), Handler: expect.Then(expect.ReplyLine("admin"))},
		{Name: "password", Pattern: expect.Literal("Password:"), Handler: expect.Then(expect.ReplyLine("secret"))},
		{Name: "prompt", Pattern: expect.MustCompile(`(?m)^(?P<host>[\w-]+)#$`)},
	})
	<-done
	if err != nil {
		t.Fatal(err)
	}
	host, ok := r.Capture("host")
	if r.Name != "prompt" || r.CaseIndex != 2 || !ok || host.Text != "router" {
		t.Fatalf("result %+v", r)
	}
	if a, b, ok := r.Indices(1); !ok || r.Buffer()[a:b] != "router" {
		t.Fatalf("indices %d %d %v", a, b, ok)
	}
	if _, _, ok := r.Indices(math.MaxInt); ok {
		t.Fatal("out-of-range group returned an index")
	}
}

func TestSession_Priority(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		opts  []expect.MatchOption
		rules []expect.Case
		want  string
	}{
		{"earliest wins", nil, nil, "a"},
		{"declaration order", []expect.MatchOption{expect.WithMatchOrder(expect.Declaration)}, nil, "b"},
		{"before rule wins", nil, []expect.Case{lit("rule", "C")}, "rule"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, p := pipe(t, expect.WithBefore(tt.rules...))
			p.say("xxAyyBzzC")
			r, err := s.Expect(t.Context(), []expect.Case{lit("b", "B"), lit("a", "A"), lit("c", "C")}, append(tt.opts, expect.WithTimeout(time.Second))...)
			if err != nil {
				t.Fatal(err)
			}
			if r.Name != tt.want {
				t.Fatalf("matched %q, want %q", r.Name, tt.want)
			}
		})
	}
}

func TestSession_RuleGroups(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithAfter(lit("after", "!")))
		p.say("!!!")
		synctest.Wait()
		rules := expect.WithRules(lit("unused", "?"), lit("call", "!"))
		r, err := s.Poll(t.Context(), []expect.Case{lit("foreground", "!")}, rules)
		if err != nil || r.Scope != expect.ScopeCase || r.CaseIndex != 0 || r.RuleIndex != -1 {
			t.Fatalf("foreground returned %v, %v", r, err)
		}
		r, err = s.Poll(t.Context(), nil, rules)
		if err != nil || r.Scope != expect.ScopeCall || r.RuleIndex != 1 || r.CaseIndex != -1 {
			t.Fatalf("call rule returned %v, %v", r, err)
		}
		r, err = s.Poll(t.Context(), nil)
		if err != nil || r.Scope != expect.ScopeAfter || r.RuleIndex != 0 || r.CaseIndex != -1 {
			t.Fatalf("after rule returned %v, %v", r, err)
		}
	})
}

func TestSession_RuleLimit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("!!")
		synctest.Wait()
		rule := lit("once", "!")
		rule.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			return expect.Continue, nil
		}
		rules := expect.WithRules(rule)
		r, err := s.Poll(t.Context(), nil, rules)
		limit, ok := errors.AsType[*expect.CaseLimitError](err)
		if !ok || limit.Scope != expect.ScopeCall || limit.RuleIndex != 0 || r.Before != "!" {
			t.Fatalf("rule limit returned %v, %v", r, err)
		}
		// A new wait starts with a fresh counter and consumes the retained byte.
		r, err = s.Poll(t.Context(), []expect.Case{{Pattern: expect.Default()}}, rules, expect.WithOutput())
		if err != nil || r.CaseIndex != 0 || r.Output != "!" {
			t.Fatalf("next poll returned %v, %v", r, err)
		}
	})
}

func TestSession_HandlerFailure(t *testing.T) {
	t.Parallel()
	const input = "head!tail"
	failure := errors.New("handler stopped")
	fail := func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		return expect.Continue, failure
	}
	for _, tt := range []struct {
		name         string
		cases        []expect.Case
		opts         []expect.MatchOption
		tail, output string
	}{
		{
			name: "consuming match", tail: "tail", output: "head!",
			cases: []expect.Case{{Pattern: expect.Literal("!"), Handler: fail}},
		},
		{
			name: "preview", tail: input,
			cases: []expect.Case{{Pattern: expect.Literal("!"), Handler: fail, NoConsume: true}},
		},
		{
			name: "timeout rule", tail: input,
			opts: []expect.MatchOption{expect.WithRules(expect.Case{Pattern: expect.Timeout(), Handler: fail})},
		},
		{
			name: "streaming fallback", tail: "!tail",
			opts: []expect.MatchOption{expect.WithStreamingFallback(fail)},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t, expect.WithBufferLimit(len(input)))
				p.say(input)
				synctest.Wait()
				r, err := s.Poll(t.Context(), tt.cases, append(tt.opts, expect.WithOutput())...)
				if !errors.Is(err, failure) || r.CaseIndex != -1 || r.RuleIndex != -1 || r.Match != "" {
					t.Fatalf("failure returned %v, %v", r, err)
				}
				if r.Before != tt.tail || r.Output != tt.output {
					t.Fatalf("pending %q, output %q, want %q, %q", r.Before, r.Output, tt.tail, tt.output)
				}
				next, err := s.Poll(t.Context(), []expect.Case{lit("tail", "tail")})
				if err != nil || next.Buffer() != r.Before {
					t.Fatalf("next poll returned %q, %v", next.Buffer(), err)
				}
			})
		})
	}
}

func TestSession_TimeoutKeepsInput(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("partial ")
		synctest.Wait()
		r, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(time.Second))
		if !errors.Is(err, expect.ErrTimeout) || r.Before != "partial " || r.CaseIndex != -1 {
			t.Fatalf("got %+v, %v", r, err)
		}
		p.say("router#")
		r, err = s.Expect(t.Context(), []expect.Case{lit("prompt", "#")})
		if err != nil || r.Before != "partial router" {
			t.Fatalf("second wait: %+v, %v", r, err)
		}
	})
}

func TestSession_TimeoutCase(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithLineEnding("\r"))
		go func() {
			p.hear("\r")
			p.say("router#")
		}()
		r, err := s.Expect(t.Context(), []expect.Case{
			lit("prompt", "#"),
			{Name: "nudge", Pattern: expect.Timeout(), Handler: func(ctx context.Context, s *expect.Session, _ expect.Result) (expect.Action, error) {
				_, err := s.SendLine(ctx, "")
				return expect.Continue, err
			}},
		}, expect.WithTimeout(5*time.Second))
		if err != nil || r.Name != "prompt" {
			t.Fatalf("got %+v, %v", r, err)
		}
	})
}

func TestSession_TimeoutPreservesMatchState(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("router#")
		synctest.Wait()

		// Neither the preview nor the timer consumes input. The same
		// candidate must settle on its original deadline, exactly once.
		var previews, timeouts int
		peek := lit("peek", "router#")
		peek.NoConsume, peek.Limit = true, 1
		peek.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			previews++
			return expect.Continue, nil
		}
		prompt := lit("prompt", "router#")
		prompt.Settle = 25 * time.Millisecond
		timer := expect.Case{Pattern: expect.Timeout(), Limit: 2}
		timer.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			timeouts++
			return expect.Continue, nil
		}
		start := time.Now()
		r, err := s.Expect(t.Context(), []expect.Case{peek, prompt, timer}, expect.WithTimeout(10*time.Millisecond))
		if err != nil || r.Name != "prompt" || time.Since(start) != prompt.Settle || previews != 1 || timeouts != 2 {
			t.Fatalf("result=%v err=%v elapsed=%v previews=%d timeouts=%d", r, err, time.Since(start), previews, timeouts)
		}
	})
}

func TestSession_IdleTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		go func() {
			for range 3 {
				_, _ = p.conn.Write([]byte("line\n"))
				time.Sleep(time.Second)
			}
		}()
		start := time.Now()
		_, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(time.Minute), expect.WithIdleTimeout(2*time.Second))
		if !errors.Is(err, expect.ErrIdleTimeout) || time.Since(start) < 4*time.Second {
			t.Fatalf("err %v after %v", err, time.Since(start))
		}
	})
}

func TestSession_EOF(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	go func() {
		_, _ = p.conn.Write([]byte("bye"))
		_ = p.conn.Close()
	}()
	r, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "#")})
	if !errors.Is(err, io.EOF) || r.Before != "bye" {
		t.Fatalf("no EOF case: %+v, %v", r, err)
	}
	r, err = s.Expect(t.Context(), []expect.Case{{Name: "end", Pattern: expect.EOF()}})
	if err != nil || r.Name != "end" || r.Before != "bye" {
		t.Fatalf("EOF case: %+v, %v", r, err)
	}
}

func TestSession_BufferLimit(t *testing.T) {
	t.Parallel()
	s, p := pipe(t, expect.WithBufferLimit(8))
	p.say("0123456789")
	_, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(time.Second))
	if !errors.Is(err, expect.ErrBufferLimit) {
		t.Fatalf("err = %v", err)
	}
	r, err := s.Expect(t.Context(), []expect.Case{{Name: "full", Pattern: expect.FullBuffer()}})
	if err != nil || r.Before != "0123456789" {
		t.Fatalf("full buffer: %+v, %v", r, err)
	}
}

func TestSettle_Overflow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithBufferLimit(4))
		p.say("body#")
		synctest.Wait()
		prompt := lit("prompt", "#")
		prompt.Settle = 20 * time.Millisecond
		start := time.Now()
		r, err := s.Expect(t.Context(), []expect.Case{prompt})
		if !errors.Is(err, expect.ErrBufferLimit) || r.Before != "body#" || time.Since(start) != 0 {
			t.Fatalf("settled despite stalled input: %v, %v after %v", r, err, time.Since(start))
		}
		// A FullBuffer case can explicitly take the same bytes.
		r, err = s.Expect(t.Context(), []expect.Case{prompt, {Name: "overflow", Pattern: expect.FullBuffer()}})
		if err != nil || r.Name != "overflow" || r.Before != "body#" {
			t.Fatalf("pending input: %v, %v", r, err)
		}
	})
}

func TestSession_CaseLimit(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	p.say("--More----More--")
	_, err := s.Expect(t.Context(), []expect.Case{
		{Name: "more", Pattern: expect.Literal("--More--"), Limit: 1, Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			return expect.Continue, nil
		}},
	}, expect.WithTimeout(time.Second))
	var le *expect.CaseLimitError
	if !errors.As(err, &le) || le.Name != "more" {
		t.Fatalf("err = %v", err)
	}
}

func TestSession_NoConsume(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	p.say("ab")
	seen := 0
	r, err := s.Expect(t.Context(), []expect.Case{
		{Name: "peek", Pattern: expect.Literal("a"), NoConsume: true, Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			seen++
			return expect.Continue, nil
		}},
		lit("b", "b"),
	}, expect.WithTimeout(time.Second))
	if err != nil || r.Name != "b" || r.Before != "a" || seen != 1 {
		t.Fatalf("got %+v %v, peeked %d", r, err, seen)
	}
}

// TestSession_NoConsumeAcrossChunks checks that a preview fires once per
// candidate even when more input arrives after it.
func TestSession_NoConsumeAcrossChunks(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	go func() {
		_, _ = p.conn.Write([]byte("a"))
		_, _ = p.conn.Write([]byte("x"))
		_, _ = p.conn.Write([]byte("b"))
	}()
	seen := 0
	r, err := s.Expect(t.Context(), []expect.Case{
		{Name: "peek", Pattern: expect.Literal("a"), NoConsume: true, Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			seen++
			return expect.Continue, nil
		}},
		lit("b", "b"),
	}, expect.WithTimeout(time.Second))
	if err != nil || r.Name != "b" || r.Before != "ax" || seen != 1 {
		t.Fatalf("got %+v %v, peeked %d", r, err, seen)
	}
}

func TestSession_Poll(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	if _, err := s.Poll(t.Context(), []expect.Case{lit("prompt", "#")}); !errors.Is(err, expect.ErrTimeout) {
		t.Fatalf("empty poll: %v", err)
	}
	p.say("router#")
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		r, err := s.Poll(t.Context(), []expect.Case{lit("prompt", "#")})
		if err == nil {
			if r.Before != "router" {
				t.Fatalf("poll %+v", r)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("poll never matched")
}

func TestSession_PollStopsAfterCancellation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("first second")
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := lit("first", "first")
		first.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			cancel()
			return expect.Continue, nil
		}
		second := lit("second", "second")
		r, err := s.Poll(ctx, []expect.Case{first, second}, expect.WithOutput())
		if !errors.Is(err, context.Canceled) || r.Before != " second" || r.Output != "first" {
			t.Fatalf("poll: before=%q output=%q err=%v", r.Before, r.Output, err)
		}
		r, err = s.Poll(t.Context(), []expect.Case{second})
		if err != nil || r.Match != "second" {
			t.Fatalf("next poll: match=%q, err=%v", r.Match, err)
		}
	})
}

func TestSession_PollContinuesAfterTimeout(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		event   expect.Pattern
		action  expect.Action
		prompt  string
		wantErr error
	}{
		{"new rule", expect.Timeout(), expect.Continue, "#", nil},
		{"no match", expect.Default(), expect.ContinueKeepTimer, "later", expect.ErrTimeout},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				p.say("ready#")
				synctest.Wait()
				calls := 0
				event := expect.Case{Pattern: tt.event, Limit: expect.Unlimited}
				event.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					calls++
					if calls > 1 {
						t.Fatal("repeated event without a new timeout")
					}
					p.say("later")
					synctest.Wait()
					return tt.action, s.SetRules([]expect.Case{lit("prompt", tt.prompt)}, nil)
				}
				r, err := s.Poll(t.Context(), []expect.Case{event})
				if calls != 1 || !errors.Is(err, tt.wantErr) || r.Buffer() != "ready#" || (err == nil && r.Match != "#") {
					t.Fatalf("handler calls %d, result %+v, err %v", calls, r, err)
				}
				next, err := s.Poll(t.Context(), []expect.Case{lit("next", "later")})
				if err != nil || next.Match != "later" {
					t.Fatalf("next poll %+v, err %v", next, err)
				}
			})
		})
	}
}

func TestSession_PollUsesQueuedInputAtEntry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("first")
		synctest.Wait()
		first := lit("first", "first")
		first.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			p.say("second")
			synctest.Wait()
			return expect.Continue, nil
		}
		second := lit("second", "second")
		if _, err := s.Poll(t.Context(), []expect.Case{first, second}); !errors.Is(err, expect.ErrTimeout) {
			t.Fatalf("poll matched input that arrived during its handler: %v", err)
		}
		if r, err := s.Poll(t.Context(), []expect.Case{second}); err != nil || r.Match != "second" {
			t.Fatalf("next poll: match=%q, err=%v", r.Match, err)
		}
	})
}

func TestStreamingFallback_RetainedPreview(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithBufferLimit(8))
		p.say("123456!x")
		synctest.Wait()
		peek := lit("preview", "!")
		peek.NoConsume, peek.Limit = true, 1
		var previews int
		peek.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			previews++
			return expect.Continue, nil
		}
		var streamed strings.Builder
		stream := expect.WithStreamingFallback(func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
			streamed.WriteString(r.Match)
			return expect.Continue, nil
		})
		r, err := s.Poll(t.Context(), []expect.Case{peek}, stream)
		if !errors.Is(err, expect.ErrTimeout) || previews != 1 || streamed.String() != "1234" || r.Before != "56!x" {
			t.Fatalf("previews=%d streamed=%q pending=%q err=%v", previews, streamed.String(), r.Before, err)
		}
		if r, err := s.Poll(t.Context(), []expect.Case{lit("tail", "56!x")}); err != nil || r.Before != "" {
			t.Fatalf("pending suffix: %+v, %v", r, err)
		}
	})
}

func TestStreamingFallback_PreviewAfterTerminalEdit(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, tail, pattern, edit string
		want                      []int // preview starts relative to the current buffer
	}{
		{"edit after preview", "56!x", "!", "\bY", []int{6}},
		{"erase and redraw preview", "56!x", "!", "\b\b!Y", []int{6, 2}},
		{"redraw last of two previews", "!6!x", "!", "\b\b!Y", []int{4, 6, 2}},
		{"redraw part of preview", "56!x", "6!", "\b\b!Y", []int{5, 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t, expect.WithTerminalFilter(), expect.WithBufferLimit(8))
				p.say("1234" + tt.tail)
				synctest.Wait()
				peek := lit("preview", tt.pattern)
				peek.NoConsume, peek.Limit = true, len(tt.want)
				var previews []int
				peek.Handler = func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
					previews = append(previews, r.Start)
					return expect.Continue, nil
				}
				var streamed strings.Builder
				stream := expect.WithStreamingFallback(func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
					streamed.WriteString(r.Match)
					p.say(tt.edit)
					synctest.Wait()
					return expect.Continue, nil
				})
				r, err := s.Expect(t.Context(), []expect.Case{peek, lit("done", "Y")}, stream, expect.WithTimeout(time.Second))
				if err != nil || !slices.Equal(previews, tt.want) || streamed.String() != "1234" || r.Before != strings.TrimSuffix(tt.tail, "x") || r.Match != "Y" {
					t.Fatalf("previews=%v streamed=%q result=%+v err=%v", previews, streamed.String(), r, err)
				}
			})
		})
	}
}

// TestWithStreamingFallback checks that a large unmatched output is handed
// out in pieces that, with the final Before, rebuild it exactly.
func TestWithStreamingFallback(t *testing.T) {
	t.Parallel()
	s, p := pipe(t, expect.WithBufferLimit(1<<20))
	body := strings.Repeat("interface GigabitEthernet0/1\n description uplink\n", 4000)
	// The prompt follows the first streamed piece: with it already
	// buffered, the prompt would match first and nothing would stream.
	first := make(chan struct{})
	go func() {
		_, _ = io.WriteString(p.conn, body)
		<-first
		_, _ = io.WriteString(p.conn, "router#")
	}()
	var streamed strings.Builder
	pieces := 0
	r, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "router#")},
		expect.WithStreamingFallback(func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
			if r.Scope != expect.ScopeStream {
				t.Errorf("scope %q", r.Scope)
			}
			streamed.WriteString(r.Match)
			if pieces++; pieces == 1 {
				close(first)
			}
			return expect.Continue, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	if pieces == 0 || streamed.String()+r.Before != body {
		t.Fatalf("%d pieces, rebuilt %d of %d bytes", pieces, streamed.Len()+len(r.Before), len(body))
	}
}

func TestSession_NoConsumeGreedyPreview(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("a")
		synctest.Wait()
		c := expect.Case{Pattern: expect.MustCompile(`(?m)^a.*|\bwrong|(b)`), NoConsume: true}
		c.Handler = func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
			if r.Match == "a" {
				p.say("wrongb")
				synctest.Wait()
				return expect.Continue, nil
			}
			return expect.Return, nil
		}
		r, err := s.Expect(t.Context(), []expect.Case{c}, expect.WithTimeout(time.Second))
		if err != nil || r.Before != "awrong" || r.Match != "b" || len(r.Captures) != 1 || r.Captures[0].Start != len("awrong") {
			t.Fatalf("preview after append: %q %q, %v", r.Before, r.Match, err)
		}
	})
}
