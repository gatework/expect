package expect_test

import (
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

// TestSession_ExchangeInterfaces resets interfaces one by one; each reset
// asks for confirmation, answered by a session rule while the Exchange
// keeps waiting for the prompt.
func TestSession_ExchangeInterfaces(t *testing.T) {
	t.Parallel()
	s, p := pipe(t, expect.WithLineEnding("\r"))
	confirm := expect.Case{Name: "confirm", Pattern: expect.MustCompile(`(?i)continue\? \[Y/N\]:`), Handler: expect.ReplyLineThenContinue("Y")}
	if err := s.SetRules([]expect.Case{confirm}, nil); err != nil {
		t.Fatal(err)
	}
	ifaces := []string{"GE1/0/1", "GE1/0/2"}
	go func() {
		for _, ifc := range ifaces {
			p.hear("clear configuration interface " + ifc + "\r")
			p.say("\r\nThis will clear the interface. Continue? [Y/N]:")
			p.hear("Y\r")
			p.say("Y\r\nInfo: Succeeded.\r\n[r1]")
		}
	}()
	prompt := []expect.Case{{Name: "prompt", Pattern: expect.Literal("[r1]")}}
	for _, ifc := range ifaces {
		r, err := s.Exchange(t.Context(), "clear configuration interface "+ifc, prompt)
		if err != nil {
			t.Fatalf("%s: %v", ifc, err)
		}
		want := "\r\nThis will clear the interface. Continue? [Y/N]:Y\r\nInfo: Succeeded.\r\n[r1]"
		if !r.Sent || r.Written != len("clear configuration interface "+ifc+"\r") {
			t.Fatalf("%s: sent=%t written=%d", ifc, r.Sent, r.Written)
		}
		if r.Name != "prompt" || r.Output != want || r.Before != "Y\r\nInfo: Succeeded.\r\n" {
			t.Fatalf("%s: name %q output %q before %q", ifc, r.Name, r.Output, r.Before)
		}
	}
}

// TestSession_ExchangeBusySendsNothing proves a busy session never sends
// the command it could not receive the answer to.
func TestSession_ExchangeBusySendsNothing(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	bg, err := s.StartBackground(t.Context(), []expect.Case{lit("never", "never")})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := s.Exchange(t.Context(), "reload", []expect.Case{lit("prompt", "#")}); !errors.Is(err, expect.ErrBusy) || r.Sent || r.Written != 0 {
		t.Fatalf("busy exchange: sent=%t written=%d err=%v", r.Sent, r.Written, err)
	}
	if err := bg.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := p.conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if n, err := p.conn.Read(make([]byte, 16)); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("peer read %d bytes, %v", n, err)
	}
}

func TestExchangeWriteEvidence(t *testing.T) {
	t.Parallel()
	const wire = "configure\r\n"
	for _, tt := range []struct {
		name   string
		read   int
		cancel bool
	}{
		{"zero byte write timeout", 0, false},
		{"partial write disconnect", 3, false},
		{"sent before disconnect", len(wire), false},
		{"sent before cancellation", len(wire), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t, expect.WithLineEnding("\r\n"), expect.WithWriteTimeout(time.Second))
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tt.read > 0 {
					go func() {
						p.hear(wire[:tt.read])
						if tt.cancel {
							cancel()
						} else {
							_ = p.conn.Close()
						}
					}()
				}
				r, err := s.Exchange(ctx, "configure", []expect.Case{lit("prompt", "#")})
				complete := tt.read == len(wire)
				if err == nil || r.Written != tt.read || r.Sent != complete {
					t.Fatalf("sent=%t written=%d err=%v", r.Sent, r.Written, err)
				}
				we, failedWrite := errors.AsType[*expect.WriteError](err)
				if failedWrite == complete || (failedWrite && we.Written != tt.read) {
					t.Fatalf("write error = %v, read %d", we, tt.read)
				}
				if tt.cancel && !errors.Is(err, context.Canceled) {
					t.Fatalf("lost cancellation: %v", err)
				}
			})
		})
	}
}

// TestThen_RestartsTimer checks the Tcl exp_continue semantics: each
// answer gets a fresh timeout, unless ThenKeepTimer is used.
func TestThen_RestartsTimer(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		handler expect.Handler
		want    error
	}{
		{"Then", expect.Then(expect.ReplyLine("y")), nil},
		{"ThenKeepTimer", expect.ThenKeepTimer(expect.ReplyLine("y")), expect.ErrTimeout},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				done := make(chan struct{})
				go func() {
					defer close(done)
					for range 2 {
						if _, err := io.WriteString(p.conn, "sure?"); err != nil {
							return
						}
						if _, err := io.ReadFull(p.conn, make([]byte, 2)); err != nil {
							return
						}
						time.Sleep(800 * time.Millisecond)
					}
					_, _ = io.WriteString(p.conn, "#")
				}()
				defer func() { _ = p.conn.Close(); <-done }()
				_, err := s.Expect(t.Context(), []expect.Case{
					{Name: "question", Pattern: expect.Literal("sure?"), Handler: tt.handler},
					lit("prompt", "#"),
				}, expect.WithTimeout(time.Second))
				if !errors.Is(err, tt.want) {
					t.Fatalf("got %v, want %v", err, tt.want)
				}
			})
		})
	}
}

// TestWithOutput checks Output collection on Expect, with captures and
// Before/Match of the returning case taken from Output.
func TestWithOutput(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	p.say("page1 --More--")
	go func() {
		p.hear(" ")
		p.say("page2\nhost r1#")
	}()
	r, err := s.Expect(t.Context(), []expect.Case{
		{Name: "more", Pattern: expect.Literal("--More--"), Handler: expect.ReplyThenContinue(" ")},
		{Name: "prompt", Pattern: expect.MustCompile(`host (?P<host>\w+)#`)},
	}, expect.WithOutput())
	if err != nil {
		t.Fatal(err)
	}
	host, _ := r.Capture("host")
	if r.Output != "page1 --More--page2\nhost r1#" || r.Before != "page2\n" || r.Match != "host r1#" || host.Text != "r1" || r.Buffer() != "page2\nhost r1#" {
		t.Fatalf("output %q before %q match %q host %q", r.Output, r.Before, r.Match, host.Text)
	}
}

// TestWithOutput_Event checks an EOF case returning collected text.
func TestWithOutput_Event(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	go func() {
		_, _ = io.WriteString(p.conn, "bye\n")
		_ = p.conn.Close()
	}()
	r, err := s.Expect(t.Context(), []expect.Case{{Name: "eof", Pattern: expect.EOF()}}, expect.WithOutput())
	if err != nil || r.Name != "eof" || r.Before != "bye\n" || r.Output != "bye\n" {
		t.Fatalf("got %+v %q %q, %v", r, r.Before, r.Output, err)
	}
}

func TestExpect_NoOutputByDefault(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	p.say("router#")
	r, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "#")})
	if err != nil || r.Output != "" || r.Before != "router" {
		t.Fatalf("got %q %q, %v", r.Output, r.Before, err)
	}
}

// TestCase_Omit checks that omitted matches (a pager, the prompt) stay out
// of Output while the text around them is kept.
func TestCase_Omit(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	p.say("page1\n --More-- ")
	go func() {
		p.hear(" ")
		p.say("page2\nAre you sure? [Y/N]")
		p.hear("Y\n")
		p.say("done\nr1#")
	}()
	r, err := s.Expect(t.Context(), []expect.Case{
		{Name: "more", Pattern: expect.Literal(" --More-- "), Omit: true, Handler: expect.ReplyThenContinue(" ")},
		{Name: "confirm", Pattern: expect.Literal("[Y/N]"), Handler: expect.ReplyLineThenContinue("Y")},
		{Name: "prompt", Pattern: expect.MustCompile(`(?P<host>r\d)#`), Omit: true},
	}, expect.WithOutput())
	if err != nil {
		t.Fatal(err)
	}
	host, _ := r.Capture("host")
	if r.Output != "page1\npage2\nAre you sure? [Y/N]done\n" || r.Before != "done\n" || r.Match != "r1#" || host.Text != "r1" {
		t.Fatalf("output %q before %q match %q host %q", r.Output, r.Before, r.Match, host.Text)
	}
}

func TestCase_OmitRejected(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	for _, c := range []expect.Case{
		{Pattern: expect.EOF(), Omit: true},
		{Pattern: expect.Literal("x"), Omit: true, NoConsume: true},
	} {
		if _, err := s.Poll(t.Context(), []expect.Case{c}); !errors.As(err, new(*expect.ConfigError)) {
			t.Errorf("%v accepted: %v", c, err)
		}
	}
}

// TestWithOutputLimit checks that the crossing match is consumed, its
// handler is skipped, and collection stops exactly at the limit.
func TestWithOutputLimit(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	p.say("0123456789 --More-- ")
	go func() {
		p.hear(" ")
		p.say("abcdefghij\nr1# next")
	}()
	prompt := lit("prompt", "#")
	prompt.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		t.Error("ran the handler for a match that crossed the output limit")
		return expect.Return, nil
	}
	r, err := s.Expect(t.Context(), []expect.Case{
		{Name: "more", Pattern: expect.Literal(" --More-- "), Omit: true, Handler: expect.ReplyThenContinue(" ")},
		prompt,
	}, expect.WithOutputLimit(15))
	if !errors.Is(err, expect.ErrOutputLimit) || r.Output != "0123456789abcde" || r.Before != " next" || r.CaseIndex != -1 {
		t.Fatalf("got %v output %q pending %q case %d", err, r.Output, r.Before, r.CaseIndex)
	}
	if r, err := s.Poll(t.Context(), []expect.Case{lit("next", " next")}); err != nil || r.Match != " next" {
		t.Fatalf("next receive: match=%q err=%v", r.Match, err)
	}
	if _, err := s.Expect(t.Context(), nil, expect.WithOutputLimit(-1)); !errors.As(err, new(*expect.ConfigError)) {
		t.Fatalf("negative limit: %v", err)
	}
}

func TestWithOutputLimit_EOF(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	go func() {
		defer p.conn.Close()
		_, _ = io.WriteString(p.conn, "abcdef")
	}()
	r, err := s.Expect(t.Context(), []expect.Case{{Pattern: expect.EOF()}}, expect.WithOutputLimit(4))
	if !errors.Is(err, expect.ErrOutputLimit) || r.Before != "" || r.Output != "abcd" {
		t.Fatalf("EOF: got %v output %q pending %q", err, r.Output, r.Before)
	}
}

func TestKeepTimer_ExpiresBeforeBufferedPrompt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("page#")
		slow := lit("pager", "page")
		slow.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			time.Sleep(2 * time.Second)
			return expect.ContinueKeepTimer, nil
		}
		if r, err := s.Expect(t.Context(), []expect.Case{slow, lit("prompt", "#")}, expect.WithTimeout(time.Second)); !errors.Is(err, expect.ErrTimeout) || r.Before != "#" {
			t.Fatalf("expired wait %+v: %v", r, err)
		}
	})
}

func TestExchange_EchoDuringWriterQueue(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		echo expect.MatchOption
	}{
		{name: "required", echo: expect.WithEcho()},
		{name: "optional", echo: expect.WithEchoWait(time.Second)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				first := make(chan error, 1)
				go func() { _, err := s.SendLine(t.Context(), "first"); first <- err }()
				synctest.Wait() // the first write owns the writer until the peer reads
				var r expect.Result
				var err error
				done := make(chan struct{})
				go func() {
					defer close(done)
					r, err = s.Exchange(t.Context(), "show", []expect.Case{lit("prompt", "#")}, tt.echo)
				}()
				synctest.Wait()
				p.say("show\r\nold#")
				synctest.Wait()
				p.hear("first\n")
				if err := <-first; err != nil {
					t.Fatal(err)
				}
				p.hear("show\n")
				p.say("show\r\nnew#")
				<-done
				if err != nil || r.Output != "\r\nnew#" || !r.Sent || r.Written != 5 {
					t.Fatalf("output %q sent=%t written=%d err=%v", r.Output, r.Sent, r.Written, err)
				}
			})
		})
	}
}

func TestExchange_EchoCanceledBeforeWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("pending")
		synctest.Wait()
		if r, err := s.Poll(t.Context(), nil); !errors.Is(err, expect.ErrTimeout) || r.Before != "pending" {
			t.Fatalf("prime input: %v %q", err, r.Before)
		}
		first := make(chan error, 1)
		go func() { _, err := s.SendLine(t.Context(), "first"); first <- err }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		r, err := s.Exchange(ctx, "show", nil, expect.WithEcho())
		p.hear("first\n")
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		if !errors.Is(err, context.DeadlineExceeded) || r.Sent || r.Written != 0 || r.Before != "pending" {
			t.Fatalf("canceled: sent=%t written=%d pending=%q err=%v", r.Sent, r.Written, r.Before, err)
		}
		if _, err := s.Poll(t.Context(), []expect.Case{lit("pending", "pending")}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestExchange_EchoOutsideSearchWindow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		go func() {
			p.hear("show\n")
			p.say("sh\r\now\r\nanswer#")
		}()
		r, err := s.Exchange(t.Context(), "show", []expect.Case{lit("outside", "answer"), lit("prompt", "#")}, expect.WithEcho(), expect.WithSearchWindow(1))
		if err != nil || r.Name != "prompt" || r.Output != "\r\nanswer#" {
			t.Fatalf("case %q output %q err=%v", r.Name, r.Output, err)
		}
	})
}

func TestExchange_EchoWithLiteralSeparator(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	go func() {
		p.hear("a\x00b\n")
		p.say("ab#\na\r\x00b\r\nanswer#")
	}()
	r, err := s.Exchange(t.Context(), "a\x00b", []expect.Case{lit("prompt", "#")}, expect.WithEcho())
	if err != nil || r.Output != "\r\nanswer#" {
		t.Fatalf("output %q, err=%v", r.Output, err)
	}
}

func TestExchange_PendingInputAtAdmission(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		first := make(chan error, 1)
		go func() { _, err := s.SendLine(t.Context(), "first"); first <- err }()
		synctest.Wait()
		done := make(chan struct{})
		var result expect.Result
		var err error
		go func() {
			defer close(done)
			result, err = s.Exchange(t.Context(), "second", nil, expect.WithEcho(), expect.WithEmptyInput())
		}()
		synctest.Wait()
		p.say("changed#")
		synctest.Wait()
		p.hear("first\n")
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		<-done
		if !errors.Is(err, expect.ErrPendingInput) || result.Sent || result.Written != 0 || result.Before != "changed#" {
			t.Fatal(result, err)
		}
		if _, err = s.Poll(t.Context(), []expect.Case{lit("pending", "changed#")}); err != nil {
			t.Fatal(err)
		}
		go func() { p.hear("read\n"); p.say("reply#") }()
		r, err := s.Exchange(t.Context(), "read", []expect.Case{lit("ready", "#")}, expect.WithEmptyInput())
		if err != nil || r.Before != "reply" || !r.Sent {
			t.Fatal(r, err)
		}
	})
}

// The matching receiver still owns the input while a handler is answering.
// A peer can retract a question while a callback waits or before a writer
// reaches the transport.
func TestEmptyInputProtectsHandlerReplies(t *testing.T) {
	for _, tc := range []struct {
		name         string
		line, queued bool
	}{
		{name: "line waiting", line: true, queued: true},
		{name: "raw waiting", queued: true},
		{name: "line buffered", line: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				go func() {
					if tc.queued {
						p.say("ask?")
					} else {
						p.say("ask?prompt#")
					}
				}()
				q := lit("ask", "ask?")
				q.Handler = func(ctx context.Context, sender *expect.Session, _ expect.Result) (expect.Action, error) {
					if tc.queued {
						p.say("prompt#")
						synctest.Wait()
					}
					ctx, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					send := sender.Send
					if tc.line {
						send = sender.SendLine
					}
					_, err := send(ctx, "answer")
					return expect.Return, err
				}
				_, err := s.Expect(t.Context(), []expect.Case{q}, expect.WithEmptyInput())
				if !errors.Is(err, expect.ErrPendingInput) || s.Err() != nil {
					t.Fatalf("reply error %v, session error %v", err, s.Err())
				}
				if _, err := s.Poll(t.Context(), []expect.Case{lit("pending", "prompt#")}); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// The initial line has reached the device even when a late prompt
// blocks the handler's answer while it waits for a concurrent writer.
func TestExchange_ReplyAdmissionPreservesReceipt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		q := lit("confirm", "ask?")
		q.Handler = func(ctx context.Context, sender *expect.Session, _ expect.Result) (expect.Action, error) {
			other := make(chan error, 1)
			go func() { _, err := sender.SendLine(ctx, "first"); other <- err }()
			synctest.Wait()
			go func() {
				synctest.Wait()
				p.say("ready#")
				synctest.Wait()
				p.hear("first\n")
			}()
			_, err := sender.SendLine(ctx, "answer")
			if err := <-other; err != nil {
				t.Error(err)
			}
			return expect.Return, err
		}
		go func() { p.hear("query\n"); p.say("ask?") }()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		r, err := s.Exchange(ctx, "query", []expect.Case{q}, expect.WithEmptyInput())
		if !errors.Is(err, expect.ErrPendingInput) || !r.Sent || r.Written != len("query\n") || r.Output != "ask?" {
			t.Fatalf("receipt=%v err=%v", r, err)
		}
		if _, err := s.Poll(t.Context(), []expect.Case{lit("pending", "ready#")}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestEmptyInputExpiresAfterHandler(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		reply := make(chan context.Context, 1)
		q := lit("confirm", "ask?")
		q.Handler = func(ctx context.Context, _ *expect.Session, _ expect.Result) (expect.Action, error) {
			reply <- ctx
			return expect.Return, nil
		}
		go func() { p.say("ask?") }()
		if _, err := s.Expect(t.Context(), []expect.Case{q}, expect.WithEmptyInput()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(<-reply), time.Second)
		defer cancel()
		check := func(n int, err error) {
			t.Helper()
			if n != 0 || !errors.Is(err, expect.ErrPendingInput) || s.Err() != nil {
				t.Fatalf("expired answer: n=%d err=%v session=%v", n, err, s.Err())
			}
		}
		check(s.SendLine(ctx, "expired"))
		check(s.SendSlow(ctx, "expired", 1, time.Second))
		check(s.SendPaced(ctx, "expired", func(int) time.Duration { return 0 }))
		check(s.SendNull(ctx, 1))
		late, err := s.Exchange(ctx, "expired", nil, expect.WithEcho())
		check(late.Written, err)
	})
}

func TestEmptyInputChecksFirstPacedByte(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		q := lit("confirm", "ask?")
		q.Handler = func(ctx context.Context, sender *expect.Session, _ expect.Result) (expect.Action, error) {
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			_, err := sender.SendPaced(ctx, "yes", func(int) time.Duration {
				p.say("ready#")
				synctest.Wait()
				return 0
			})
			return expect.Return, err
		}
		p.say("ask?")
		_, err := s.Expect(t.Context(), []expect.Case{q}, expect.WithEmptyInput())
		if !errors.Is(err, expect.ErrPendingInput) || s.Err() != nil {
			t.Fatalf("pending input: err=%v session=%v", err, s.Err())
		}
		if _, err := s.Poll(t.Context(), []expect.Case{lit("new", "ready#")}); err != nil {
			t.Fatal(err)
		}
	})
}

// A late prompt and a question can arrive in one transport read. The
// original write stays acknowledged by the transport, never the stale reply.
func TestExchangeGuardedSessionRulePreservesTrailingInput(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithWriteTimeout(time.Second))
		q := lit("question", "continue?")
		q.Handler = expect.ReplyLineThenContinue("Y")
		if err := s.SetRules([]expect.Case{q}, nil); err != nil {
			t.Fatal(err)
		}
		go func() {
			p.hear("query\n")
			p.say("query\r\ncontinue?new#")
		}()
		r, err := s.Exchange(t.Context(), "query", []expect.Case{lit("done", "done#")}, expect.WithEmptyInput(), expect.WithEcho())
		if !errors.Is(err, expect.ErrPendingInput) || !r.Sent || r.Written != len("query\n") || s.Err() != nil {
			t.Fatalf("guarded exchange: %+v, %v", r, err)
		}
		if _, err := s.Poll(t.Context(), []expect.Case{lit("prompt", "new#")}); err != nil {
			t.Fatal("trailing prompt lost", err)
		}
	})
}

func TestExchangeEchoDeadlines(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                       string
		echo                       expect.MatchOption
		input                      string
		after, idle, timeout, want time.Duration
		cause                      error
	}{
		{"silent during echo", expect.WithEchoWait(time.Minute), "", 0, time.Second, 2 * time.Minute, time.Second, expect.ErrIdleTimeout},
		{"silent after optional miss", expect.WithEchoWait(300 * time.Millisecond), "", 0, time.Second, 0, time.Second, expect.ErrIdleTimeout},
		{"partial input resets idle", expect.WithEchoWait(800 * time.Millisecond), "part", 500 * time.Millisecond, time.Second, 0, 1500 * time.Millisecond, expect.ErrIdleTimeout},
		{"optional miss uses relative budget", expect.WithEchoWait(300 * time.Millisecond), "", 0, 0, time.Second, time.Second, expect.ErrTimeout},
		{"optional miss at deadline", expect.WithEchoWait(time.Second), "part", 400 * time.Millisecond, 0, time.Second, time.Second, expect.ErrTimeout},
		{"input after optional miss resets idle", expect.WithEchoWait(300 * time.Millisecond), "part", 800 * time.Millisecond, time.Second, 0, 1800 * time.Millisecond, expect.ErrIdleTimeout},
		{"late required echo", expect.WithEcho(), "show", 750 * time.Millisecond, 0, time.Second, time.Second, expect.ErrTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				go func() {
					p.hear("show\n")
					if tc.input != "" {
						time.Sleep(tc.after)
						_, _ = io.WriteString(p.conn, tc.input)
					}
				}()
				start := time.Now()
				r, err := s.Exchange(t.Context(), "show", []expect.Case{lit("prompt", "#")}, tc.echo, expect.WithIdleTimeout(tc.idle), expect.WithTimeout(tc.timeout))
				if d := time.Since(start); !errors.Is(err, tc.cause) || d != tc.want || !r.Sent || r.Written != 5 {
					t.Fatalf("elapsed %v, want %v, sent %t written %d, err %v", d, tc.want, r.Sent, r.Written, err)
				}
				if tc.input == "part" && r.Before != tc.input {
					t.Fatalf("missing pending input %q", r.Before)
				}
			})
		})
	}
}

func TestExchangeContinueAfterEcho(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		action expect.Action
		want   time.Duration
	}{
		{"reset", expect.Continue, 1750 * time.Millisecond},
		{"keep", expect.ContinueKeepTimer, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				go func() {
					p.hear("show\n")
					time.Sleep(750 * time.Millisecond)
					_, _ = io.WriteString(p.conn, "show!")
				}()
				page := lit("page", "!")
				page.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) { return tc.action, nil }
				start := time.Now()
				r, err := s.Exchange(t.Context(), "show", []expect.Case{page}, expect.WithEcho(), expect.WithTimeout(time.Second))
				if d := time.Since(start); !errors.Is(err, expect.ErrTimeout) || d != tc.want || r.Output != "!" {
					t.Fatalf("elapsed %v, want %v, output %q, err %v", d, tc.want, r.Output, err)
				}
			})
		})
	}
}

func TestExchangeOptionalEchoAtEOF(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, body string
		end        error
		required   bool
		wantCase   int
	}{
		{"prompt", "done#", io.EOF, false, 0},
		{"tail", "done", io.EOF, false, 1},
		{"empty", "", io.EOF, false, 1},
		{"strict", "done#", io.EOF, true, -1},
		{"truncated", "done#", errors.Join(io.EOF, io.ErrUnexpectedEOF), false, -1},
		{"read timeout", "done#", expect.ErrTimeout, false, -1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				in, reply := io.Pipe()
				command, out := io.Pipe()
				defer command.Close()
				defer out.Close()
				var echo expect.Event
				s, err := expect.NewSession(inputStream{in, out}, expect.WithObserver(func(ev expect.Event) {
					if ev.Op == expect.OpEcho {
						echo = ev
					}
				}))
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				go func() {
					_, _ = io.ReadFull(command, make([]byte, len("show\n")))
					if tt.body != "" {
						_, _ = io.WriteString(reply, tt.body)
					}
					_ = reply.CloseWithError(tt.end)
				}()
				opt := expect.WithEchoWait(time.Second)
				if tt.required {
					opt = expect.WithEcho()
				}
				start := time.Now()
				cases := []expect.Case{lit("prompt", "#"), {Pattern: expect.EOF()}}
				r, err := s.Exchange(t.Context(), "show", cases, opt)
				if !r.Sent || r.Written != len("show\n") || time.Since(start) != 0 {
					t.Fatalf("sent=%t written=%d elapsed=%v", r.Sent, r.Written, time.Since(start))
				}
				if tt.wantCase < 0 {
					if !errors.Is(err, expect.ErrNoEcho) || !errors.Is(err, tt.end) || r.Before != tt.body || r.CaseIndex != -1 {
						t.Fatalf("lost failure or input: %+v, err=%v", r, err)
					}
					return
				}
				if err != nil || r.CaseIndex != tt.wantCase || r.Output != tt.body || echo.Err != expect.ClassEOF {
					t.Fatalf("result=%+v echo=%v err=%v", r, echo.Err, err)
				}
			})
		})
	}
}

func TestExchangeOptionalEchoAtDeadline(t *testing.T) {
	t.Parallel()
	for _, delay := range []time.Duration{time.Second, 2 * time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				go func() {
					p.hear("show\n")
					p.say("ok#tail")
				}()
				start := time.Now()
				r, err := s.Exchange(t.Context(), "show", []expect.Case{lit("prompt", "#")}, expect.WithEchoWait(delay), expect.WithTimeout(time.Second))
				if d := time.Since(start); err != nil || d != time.Second || r.Output != "ok#" {
					t.Fatalf("elapsed %v, output %q, err %v", d, r.Output, err)
				}
				if _, err := s.Poll(t.Context(), []expect.Case{lit("tail", "tail")}); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
