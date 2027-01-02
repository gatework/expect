package expect_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

func TestRelay_HandlerEndsWithSource(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		entered := make(chan struct{})
		handler := func(ctx context.Context, _ *expect.Session, _ expect.Result) (expect.Action, error) {
			close(entered)
			<-ctx.Done()
			return expect.Return, ctx.Err()
		}
		done := make(chan error, 1)
		go func() {
			done <- expect.Relay(ctx, []expect.Route{{Source: s, Cases: []expect.Case{{Pattern: expect.Literal("ready"), Handler: handler}}}})
		}()
		p.say("ready")
		<-entered
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, expect.ErrClosed) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("relay returned %v", err)
		}
	})
}

// TestRelay_RedactLater checks the same for a running Relay's output.
func TestRelay_RedactLater(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		src, ps := pipe(t)
		var tee syncBuffer
		errc := make(chan error, 1)
		go func() {
			errc <- expect.Relay(t.Context(), []expect.Route{{Source: src, Output: &tee, Cases: []expect.Case{lit("end", "END")}}})
		}()
		ps.say("one\n")
		synctest.Wait()
		if !func() bool { return tee.String() == "one\n" }() {
			t.Fatal("condition not reached")
		}
		if err := src.Redact("s3cret"); err != nil {
			t.Fatal(err)
		}
		ps.say("key s3cret\nEND")
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
		if got := tee.String(); got != "one\nkey ******\n" {
			t.Fatalf("tee %q", got)
		}
	})
}

func TestRelay(t *testing.T) {
	t.Parallel()
	src, ps := pipe(t)
	dst, pd := pipe(t)
	var tee syncBuffer
	ps.say("line1\nSECRET-TOKEN\nline2\nEND")
	errc := make(chan error, 1)
	go func() {
		errc <- expect.Relay(t.Context(), []expect.Route{{
			Source: src, Targets: []*expect.Session{dst}, Output: &tee,
			Cases: []expect.Case{
				{Name: "token", Pattern: expect.Literal("SECRET-TOKEN\n"), Limit: expect.Unlimited, Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					return expect.Continue, nil
				}},
				lit("end", "END"),
			},
		}})
	}()
	pd.hear("line1\nline2\n")
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if tee.String() != "line1\nline2\n" {
		t.Fatalf("tee %q", tee.String())
	}
}

func TestRelay_ReturnFlushesRedactedTail(t *testing.T) {
	t.Parallel()
	for _, fail := range []bool{false, true} {
		src, ps := pipe(t)
		dst, pd := pipe(t)
		if err := src.RedactPattern(regexp.MustCompile("key=(.+)")); err != nil {
			t.Fatal(err)
		}
		var output bytes.Buffer
		var writer io.Writer = &output
		if fail {
			reader, pipeWriter := io.Pipe()
			_ = reader.Close()
			writer = pipeWriter
		}
		ps.say("key=fixture<END>")
		done := make(chan error, 1)
		go func() {
			done <- expect.Relay(t.Context(), []expect.Route{{
				Source: src, Targets: []*expect.Session{dst}, Output: writer,
				Cases: []expect.Case{lit("end", "<END>")},
			}})
		}()
		pd.hear("key=fixture")
		if err := <-done; fail {
			if !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("final write = %v", err)
			}
		} else if err != nil || output.String() != "key="+expect.Mask {
			t.Fatalf("output %q, err %v", output.String(), err)
		}
	}
}

func TestRelay_NoConsumeForwardsOnce(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		matches bool
		want    string
	}{
		{"withhold", false, "head-key-gap-tail-more"},
		{"forward", true, "head-key<P>-gap-tail<P>-more<END>"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				src, ps := pipe(t)
				if err := src.Redact("key"); err != nil {
					t.Fatal(err)
				}
				var targets []*expect.Session
				var streams []chan string
				for range 2 {
					target, pd := pipe(t)
					targets = append(targets, target)
					stream := make(chan string, 1)
					streams = append(streams, stream)
					go func() {
						data, _ := io.ReadAll(pd.conn)
						stream <- string(data)
					}()
				}
				var tee bytes.Buffer
				var previews int
				done := make(chan error, 1)
				go func() {
					done <- expect.Relay(t.Context(), []expect.Route{{
						Source: src, Targets: targets, Output: &tee, ForwardMatches: tt.matches,
						Cases: []expect.Case{
							{Pattern: expect.Literal("<P>"), NoConsume: true, Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
								previews++
								return expect.Continue, nil
							}},
							lit("end", "<END>"),
						},
					}})
				}()
				_, _ = io.WriteString(ps.conn, "head-key<P>-gap")
				synctest.Wait()
				_, _ = io.WriteString(ps.conn, "-tail<P>-more<END>")
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if previews != 2 {
					t.Errorf("preview called %d times, want 2", previews)
				}
				for i, target := range targets {
					_ = target.Close()
					if got := <-streams[i]; got != tt.want {
						t.Errorf("target %d got %q, want %q", i, got, tt.want)
					}
				}
				if want := strings.Replace(tt.want, "key", expect.Mask, 1); tee.String() != want {
					t.Errorf("tee got %q, want %q", tee.String(), want)
				}
			})
		})
	}
}

// TestRelay_HoldsSessionRulePrefix checks that a session rule split
// across chunks is held back, matched and answered rather than forwarded.
func TestRelay_HoldsSessionRulePrefix(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		pager := expect.Case{Name: "more", Pattern: expect.Literal("--More--"), Limit: expect.Unlimited, Handler: expect.ReplyThenContinue(" ")}
		src, ps := pipe(t, expect.WithBefore(pager))
		var tee syncBuffer
		errc := make(chan error, 1)
		go func() {
			errc <- expect.Relay(t.Context(), []expect.Route{{Source: src, Output: &tee, Cases: []expect.Case{lit("end", "END")}}})
		}()
		_, _ = io.WriteString(ps.conn, "line1\n--Mo")
		synctest.Wait()
		_, _ = io.WriteString(ps.conn, "re--")
		ps.hear(" ")
		_, _ = io.WriteString(ps.conn, "line2\nEND")
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
		if tee.String() != "line1\nline2\n" {
			t.Fatalf("tee %q", tee.String())
		}
	})
}

func TestRelay_RejectsSharedSource(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	err := expect.Relay(t.Context(), []expect.Route{{Source: s}, {Source: s}})
	if _, ok := errors.AsType[*expect.ConfigError](err); !ok {
		t.Fatalf("err = %v", err)
	}
}

func TestRelay_AllAcrossChunks(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		var out bytes.Buffer
		both := expect.All(expect.Literal("A"), expect.Literal("B"))
		done := make(chan error, 1)
		go func() {
			done <- expect.Relay(t.Context(), []expect.Route{{
				Source: s, Output: &out, Cases: []expect.Case{{Pattern: both}},
			}})
		}()
		p.say("xA")
		synctest.Wait()
		p.say("B")
		synctest.Wait()
		_ = p.conn.Close()
		if err := <-done; err != nil || out.String() != "x" {
			t.Fatalf("forwarded %q, err=%v", out.String(), err)
		}
	})
}

func TestRelay_ReturnDuringTargetWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, pa := pipe(t)
		b, pb := pipe(t)
		dst, _ := pipe(t) // nobody reads, so the admitted write blocks
		done := make(chan error, 1)
		go func() {
			done <- expect.Relay(t.Context(), []expect.Route{
				{Source: a, Targets: []*expect.Session{dst}},
				{Source: b, Cases: []expect.Case{lit("end", "END")}},
			})
		}()
		pa.say("more")
		synctest.Wait()
		pb.say("END")
		err := <-done
		route, ok := errors.AsType[*expect.RouteError](err)
		if !ok || route.Route != 0 || route.Target != 0 || route.Written != 0 {
			t.Fatalf("Relay=%v, destination=%v", err, dst.Err())
		}
		if _, ok := errors.AsType[*expect.WriteError](route); !ok {
			t.Fatalf("missing write failure: %v", route)
		}
	})
}

func TestRelay_AbnormalHandler(t *testing.T) {
	t.Parallel()
	for _, kind := range []expect.CallbackFailure{expect.CallbackExited, expect.CallbackPanicked} {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				idle, _ := pipe(t)
				if err := s.RedactPattern(regexp.MustCompile(`^field (\w+) END ok$`)); err != nil {
					t.Fatal(err)
				}
				c := lit("exit", " END")
				c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					if kind == expect.CallbackPanicked {
						panic("sensitive value")
					}
					runtime.Goexit()
					return expect.Return, nil
				}
				p.say("complete\nfield fixture END ok\nnext!")
				synctest.Wait()
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				var out bytes.Buffer
				err := expect.Relay(ctx, []expect.Route{{Source: s, Cases: []expect.Case{c}, Output: &out}, {Source: idle}})
				ce, ok := errors.AsType[*expect.CallbackError](err)
				if !ok || ce.Kind != kind || strings.Contains(err.Error(), "sensitive value") || ctx.Err() != nil {
					t.Fatalf("Relay=%v, context=%v", err, ctx.Err())
				}
				if out.String() != "complete\nfield "+expect.Mask {
					t.Fatalf("final output %q", out.String())
				}
				if r, err := s.Poll(t.Context(), []expect.Case{lit("tail", " ok\nnext!")}); err != nil || r.Before != "" {
					t.Fatalf("pending input: %+v, %v", r, err)
				}
			})
		})
	}
}

func TestRelay_AbnormalHandlerAndFlushFailure(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	if err := s.RedactPattern(regexp.MustCompile(`^field (\w+) END ok$`)); err != nil {
		t.Fatal(err)
	}
	p.say("complete\nfield fixture END")
	c := lit("exit", " END")
	c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		panic("private handler details")
	}
	out := &failingOutput{failAt: 2, cause: privateIOError("private output details")}
	err := forwardPending(t.Context(), s, out, []expect.Case{c}, true)
	ce, ok := errors.AsType[*expect.CallbackError](err)
	if !ok || ce.Kind != expect.CallbackPanicked || out.calls != 2 || !errors.Is(err, out.cause) || strings.Contains(err.Error(), "private") {
		t.Fatalf("calls=%d, err=%v", out.calls, err)
	}
}

func TestRelay_TypedNilOutput(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	var out *bytes.Buffer
	err := expect.Relay(t.Context(), []expect.Route{{Source: s, Output: out}})
	if _, ok := errors.AsType[*expect.ConfigError](err); !ok {
		t.Fatalf("Relay=%v", err)
	}
}

func TestRelay_RejectsBeforeForwarding(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, input, want, pending string
		pattern                    expect.Pattern
	}{
		{name: "case limit", input: "a!b!", pattern: expect.Literal("!"), want: "a!", pending: "b!"},
		{name: "empty match", input: " a", pattern: expect.MustCompile(`\b`), pending: " a"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, p := pipe(t)
			p.say(tt.input)
			c := expect.Case{Pattern: tt.pattern, Limit: 1}
			c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
				return expect.Continue, nil
			}
			var out bytes.Buffer
			route := expect.Route{Source: s, Output: &out, ForwardMatches: true, Cases: []expect.Case{c}}
			err := expect.Relay(t.Context(), []expect.Route{route}, expect.WithTimeout(time.Second))
			_, limited := errors.AsType[*expect.CaseLimitError](err)
			if tt.want == "" && !errors.Is(err, expect.ErrEmptyMatch) || tt.want != "" && !limited {
				t.Fatalf("unexpected relay error: %v", err)
			}
			r, err := s.Poll(t.Context(), nil)
			if !errors.Is(err, expect.ErrTimeout) || r.Before != tt.pending || out.String() != tt.want {
				t.Fatalf("forwarded %q, pending %q, err=%v", out.String(), r.Before, err)
			}
		})
	}
}

func TestRelay_OverflowPreservesHeldPrefix(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithBufferLimit(4))
		var out bytes.Buffer
		p.say("hello")
		route := expect.Route{Source: s, Output: &out, Cases: []expect.Case{lit("hold", "hello!")}}
		err := expect.Relay(t.Context(), []expect.Route{route}, expect.WithTimeout(time.Second))
		if !errors.Is(err, expect.ErrBufferLimit) || out.Len() != 0 {
			t.Fatalf("forwarded %q, err=%v", out.String(), err)
		}
		r, err := s.Poll(t.Context(), []expect.Case{{Pattern: expect.FullBuffer()}})
		if err != nil || r.Before != "hello" {
			t.Fatalf("held prefix = %q, err=%v", r.Before, err)
		}
	})
}

func TestRelay_PullsQueuedInputBeforeFlush(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("gohello")
		synctest.Wait()
		start := lit("start", "go")
		start.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			p.say("!#")
			time.Sleep(80 * time.Millisecond) // wake and flush are both ready
			return expect.Continue, nil
		}
		var out bytes.Buffer
		route := expect.Route{
			Source: s, Output: &out,
			Cases: []expect.Case{start, lit("hold", "hello!"), lit("end", "#")},
		}
		err := expect.Relay(t.Context(), []expect.Route{route}, expect.WithTimeout(time.Second))
		if err != nil || out.Len() != 0 {
			t.Fatalf("forwarded %q, err=%v", out.String(), err)
		}
	})
}

func TestRelay_SharedOutput(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, pa := pipe(t)
		b, pb := pipe(t)
		var out bytes.Buffer
		pa.say("a")
		pb.say("b")
		synctest.Wait()
		routes := []expect.Route{{Source: a, Output: &out}, {Source: b, Output: &out}}
		err := expect.Relay(t.Context(), routes, expect.WithTimeout(time.Second))
		if !errors.Is(err, expect.ErrTimeout) || out.String() != "ab" && out.String() != "ba" {
			t.Fatalf("shared output %q, err=%v", out.String(), err)
		}
	})
}

func TestRelay_PreviewsInOneRead(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name        string
		pattern     expect.Pattern
		input, want string
		offsets     []int
	}{
		{name: "literal", pattern: expect.Literal("<P>"), input: "a<P>b<P>c!", want: "abc", offsets: []int{1, 5}},
		{name: "folded", pattern: expect.Literal("k").Fold(), input: "aKbKc!", want: "abc", offsets: []int{1, 5}},
		{name: "regexp", pattern: expect.MustCompile(`<([PQ])>`), input: "a<P>b<Q>c!", want: "abc", offsets: []int{1, 5}},
		{name: "word boundary", pattern: expect.MustCompile(`\bX`), input: "XX X!", want: "X ", offsets: []int{0, 3}},
		{name: "line start", pattern: expect.MustCompile(`(?m)^X`), input: "XX\nX!", want: "X\n", offsets: []int{0, 3}},
		{name: "all", pattern: expect.All(expect.Literal("A"), expect.Literal("B")), input: "ABcBA!", want: "c", offsets: []int{0, 3}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			src, p := pipe(t)
			var out bytes.Buffer
			var offsets []int
			preview := expect.Case{Pattern: tt.pattern, NoConsume: true}
			preview.Handler = func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
				offsets = append(offsets, r.Start)
				if r.Buffer() != tt.input[:r.End] || r.Before != tt.input[:r.Start] {
					t.Errorf("bad preview bounds: %+v", r)
				}
				if len(r.Captures) > 0 {
					c := r.Captures[0]
					if c.Start != r.Start+1 || c.Text != tt.input[c.Start:c.End] {
						t.Errorf("capture: %+v", c)
					}
				}
				return expect.Continue, nil
			}
			p.say(tt.input)
			route := expect.Route{Source: src, Output: &out, Cases: []expect.Case{preview, lit("end", "!")}}
			if err := expect.Relay(t.Context(), []expect.Route{route}); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(offsets, tt.offsets) || out.String() != tt.want {
				t.Errorf("previews %v, forwarded %q", offsets, out.String())
			}
		})
	}
}

func TestRelay_SlidingWindowAssertion(t *testing.T) {
	t.Parallel()
	line := expect.MustCompile(`(?m)^abc$`)
	for _, tt := range []struct {
		name        string
		pattern     expect.Pattern
		window      int
		first, next string
	}{
		{"regexp", line, 5, "xabc\n", "x"},
		{"all", expect.All(line, expect.Literal("!")), 9, "xabc\nabc\n", "!"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				var out bytes.Buffer
				done := make(chan error, 1)
				go func() {
					c := expect.Case{Pattern: tt.pattern}
					route := expect.Route{Source: s, Output: &out, Cases: []expect.Case{c}}
					done <- expect.Relay(t.Context(), []expect.Route{route}, expect.WithSearchWindow(tt.window))
				}()
				p.say(tt.first)
				synctest.Wait()
				p.say(tt.next)
				synctest.Wait()
				_ = p.conn.Close()
				if err := <-done; err != nil || out.String() != "x" {
					t.Fatalf("forwarded %q, err=%v", out.String(), err)
				}
			})
		})
	}
}

type panicOutput struct{}

func (panicOutput) Write([]byte) (int, error) { panic("private output details") }

func TestRelay_FinalOutputPanic(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	if err := s.RedactPattern(regexp.MustCompile(`key=(.+)`)); err != nil {
		t.Fatal(err)
	}
	p.say("key=fixture!")
	cause := errors.New("handler failed")
	c := lit("end", "!")
	c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		return expect.Return, cause
	}
	err := forwardPending(t.Context(), s, panicOutput{}, []expect.Case{c}, true)
	ce, ok := errors.AsType[*expect.CallbackError](err)
	if !ok || ce.Kind != expect.CallbackPanicked || !errors.Is(err, cause) || strings.Contains(err.Error(), "private output details") {
		t.Fatalf("Relay returned %v", err)
	}
}
