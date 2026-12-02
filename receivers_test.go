package expect_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"regexp"
	"strings"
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
	s, p := pipe(t)
	b, err := s.StartBackground(t.Context(), []expect.Case{{Pattern: expect.Literal("boom"), Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		panic("device said boom")
	}}})
	if err != nil {
		t.Fatal(err)
	}
	p.say("boom")
	_, err = b.Wait(t.Context())
	var ce *expect.CallbackError
	if !errors.As(err, &ce) || ce.Kind != expect.CallbackPanicked {
		t.Fatalf("err = %v", err)
	}
}

func TestGroup_Expect(t *testing.T) {
	t.Parallel()
	a, pa := pipe(t, expect.WithLabel("a"))
	b, pb := pipe(t, expect.WithLabel("b"))
	g, err := expect.NewGroup(a, b)
	if err != nil {
		t.Fatal(err)
	}
	pb.say("standby#")
	s, r, err := g.Expect(t.Context(), []expect.Case{
		{Name: "active", Pattern: expect.Literal("active#")},
		{Name: "standby", Pattern: expect.Literal("standby#"), Sessions: []*expect.Session{b}},
	}, expect.WithTimeout(time.Second))
	if err != nil || s != b || r.Name != "standby" {
		t.Fatalf("got %v %+v %v", s, r, err)
	}
	pa.say("standby#")
	if _, _, err := g.Expect(t.Context(), []expect.Case{{Name: "standby", Pattern: expect.Literal("standby#"), Sessions: []*expect.Session{b}}}, expect.WithTimeout(100*time.Millisecond)); !errors.Is(err, expect.ErrTimeout) {
		t.Fatalf("selector ignored: %v", err)
	}
}

func TestGroup_AddRemove(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, _ := pipe(t)
		b, pb := pipe(t)
		g, err := expect.NewGroup(a)
		if err != nil {
			t.Fatal(err)
		}
		type res struct {
			s   *expect.Session
			err error
		}
		done := make(chan res, 1)
		go func() {
			s, _, err := g.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(5*time.Second))
			done <- res{s, err}
		}()
		synctest.Wait()
		if err := g.Add(t.Context(), b); err != nil {
			t.Fatal(err)
		}
		if err := g.Remove(t.Context(), a); err != nil {
			t.Fatal(err)
		}
		pb.say("b#")
		got := <-done
		if got.err != nil || got.s != b {
			t.Fatalf("got %v %v", got.s, got.err)
		}
		if _, err := expect.NewGroup(a, a); err == nil {
			t.Fatal("duplicate member accepted")
		}
	})
}

func TestSession_Interact(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		if err := s.Redact("s3cret"); err != nil {
			t.Fatal(err)
		}
		opIn, opWrite := io.Pipe()
		var out syncBuffer
		errc := make(chan error, 1)
		go func() {
			errc <- s.Interact(t.Context(), opIn, &out, expect.WithInteractInputCases(
				expect.Case{Name: "macro", Pattern: expect.Literal("~v"), Handler: func(ctx context.Context, s *expect.Session, _ expect.Result) (expect.Action, error) {
					_, err := s.SendLine(ctx, "show version")
					return expect.Continue, err
				}},
			))
		}()
		p.say("banner s3cret\nrouter#")
		synctest.Wait()
		if !func() bool { return strings.Contains(out.String(), "router#") }() {
			t.Fatal("condition not reached")
		}
		go func() {
			_, _ = opWrite.Write([]byte("~"))
			_, _ = opWrite.Write([]byte("vterm len 0\n"))
		}()
		p.hear("show version\n")
		p.hear("term len 0\n")
		_, _ = opWrite.Write([]byte{0x1d})
		if err := <-errc; err != nil {
			t.Fatalf("Interact: %v", err)
		}
		if got := out.String(); strings.Contains(got, "s3cret") || !strings.Contains(got, "banner ******") {
			t.Fatalf("operator saw %q", got)
		}
		if _, err := opWrite.Write([]byte("x")); err == nil {
			t.Fatal("input not closed")
		}
	})
}

// TestSession_InteractRedactLater checks that a secret registered while
// an operator is attached is masked in what the operator sees next.
func TestSession_InteractRedactLater(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		opIn, _ := io.Pipe()
		var out syncBuffer
		errc := make(chan error, 1)
		go func() { errc <- s.Interact(t.Context(), opIn, &out) }()
		p.say("router#")
		synctest.Wait()
		if !func() bool { return strings.Contains(out.String(), "router#") }() {
			t.Fatal("condition not reached")
		}
		if err := s.Redact("s3cret"); err != nil {
			t.Fatal(err)
		}
		p.say("key s3cret\nrouter#")
		synctest.Wait()
		if !func() bool { return strings.Count(out.String(), "router#") == 2 }() {
			t.Fatal("condition not reached")
		}
		_ = p.conn.Close()
		if err := <-errc; err != nil {
			t.Fatalf("Interact: %v", err)
		}
		if got := out.String(); strings.Contains(got, "s3cret") || !strings.Contains(got, "key ******") {
			t.Fatalf("operator saw %q", got)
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

func TestSession_InteractOutputCase(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	opIn, _ := io.Pipe()
	var out syncBuffer
	p.say("Connection closed by foreign host")
	err := s.Interact(t.Context(), opIn, &out, expect.WithInteractOutputCases(lit("closed", "closed by foreign host")))
	if err != nil {
		t.Fatal(err)
	}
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

func TestSession_InteractInputTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, _ := pipe(t)
		opIn, _ := io.Pipe()
		var out syncBuffer
		err := s.Interact(t.Context(), opIn, &out, expect.WithInteractInputTimeout(time.Minute),
			expect.WithInteractInputCases(expect.Case{Name: "idle", Pattern: expect.Timeout()}))
		if err != nil {
			t.Fatalf("Interact: %v", err)
		}
	})
}

func TestSession_InteractOperatorEOF(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	opIn, opWrite := io.Pipe()
	var out syncBuffer
	errc := make(chan error, 1)
	go func() { errc <- s.Interact(t.Context(), opIn, &out) }()
	go func() { _, _ = opWrite.Write([]byte("exit\n")); _ = opWrite.Close() }()
	p.hear("exit\n")
	if err := <-errc; err != nil {
		t.Fatalf("Interact: %v", err)
	}
}

func TestSession_InteractOutputTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, _ := pipe(t)
		opIn, _ := io.Pipe()
		var out syncBuffer
		err := s.Interact(t.Context(), opIn, &out, expect.WithInteractMatchOptions(expect.WithTimeout(time.Minute)))
		if !errors.Is(err, expect.ErrTimeout) {
			t.Fatalf("got %v, want ErrTimeout", err)
		}
	})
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

func TestGroup_CloseCancelsHandler(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	g, err := expect.NewGroup(s)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, _, err := g.Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("#"), Handler: func(ctx context.Context, _ *expect.Session, _ expect.Result) (expect.Action, error) {
			close(entered)
			<-ctx.Done()
			return expect.Return, ctx.Err()
		}}})
		done <- err
	}()
	p.say("#")
	<-entered
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("handler remained blocked after Close")
	}
}

func TestInteract_LocalEchoRedactedAcrossCases(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	if err := s.Redact("secret"); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	a := lit("first", "sec")
	a.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		return expect.Continue, nil
	}
	err := s.Interact(t.Context(), io.NopCloser(strings.NewReader("secret!")), &out, expect.WithInteractInputCases(a, lit("last", "ret!")), expect.WithInteractEcho(true), expect.WithInteractInputForward(false))
	if err != nil || out.String() != "******!" {
		t.Fatalf("echo %q: %v", out.String(), err)
	}
}

func TestGroup_HandlerPanicReleasesLeases(t *testing.T) {
	t.Parallel()
	a, p := pipe(t)
	b, q := pipe(t)
	g, err := expect.NewGroup(a, b)
	if err != nil {
		t.Fatal(err)
	}
	p.say("!")
	func() {
		defer func() {
			if recover() == nil {
				t.Error("expected handler panic")
			}
		}()
		_, _, _ = g.Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("!"), Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) { panic("handler") }}})
	}()
	q.say("#")
	if member, _, err := g.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(time.Second)); err != nil || member != b {
		t.Fatalf("group reuse: %v %v", member, err)
	}
}
