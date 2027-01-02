package expect_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/text/encoding/simplifiedchinese"

	"github.com/gatework/expect"
)

// TestTerminalFilter_HuaweiPager plays a Huawei-style pager that erases
// itself with cursor-left after the answer, and a colored prompt.
func TestTerminalFilter_HuaweiPager(t *testing.T) {
	t.Parallel()
	var tap memoryTap
	s, p := pipe(t, expect.WithTerminalFilter(), expect.WithTap(&tap))
	const first = "display interface brief\r\nGE0/0/1 up\r\n  ---- More ----"
	const second = "\x1b[42D                                          \x1b[42DGE0/0/2 down\r\n\x1b[1;32m<HUAWEI>\x1b[0m"
	p.say(first)
	go func() {
		p.hear(" ")
		p.say(second)
	}()
	r, err := s.Expect(t.Context(), []expect.Case{
		{Name: "more", Pattern: expect.Literal("---- More ----"), Omit: true, Handler: expect.ReplyThenContinue(" ")},
		{Name: "prompt", Pattern: expect.Line("<HUAWEI>"), Omit: true},
	}, expect.WithOutput())
	if err != nil {
		t.Fatal(err)
	}
	if want := "display interface brief\r\nGE0/0/1 up\r\n  GE0/0/2 down\r\n"; r.Output != want || r.Match != "<HUAWEI>" {
		t.Fatalf("output %q match %q, want %q", r.Output, r.Match, want)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := tap.received.String(); got != first+second || tap.sent.String() != " " {
		t.Fatalf("tap received %q, sent %q", got, tap.sent.String())
	}
}

// TestTerminalFilter_InteractRaw checks that an operator still receives
// the control sequences.
func TestTerminalFilter_InteractRaw(t *testing.T) {
	t.Parallel()
	s, p := pipe(t, expect.WithTerminalFilter())
	opIn, _ := io.Pipe()
	var out syncBuffer
	p.say("\x1b[1mr1#\x1b[0m")
	err := s.Interact(t.Context(), opIn, &out, expect.WithInteractOutputCases(lit("prompt", "#\x1b[0m")))
	if err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != "\x1b[1mr1#\x1b[0m" {
		t.Fatalf("operator saw %q", got)
	}
}

func TestTerminalFilter_RawHandoff(t *testing.T) {
	t.Parallel()
	for _, relay := range []bool{false, true} {
		name := "interact"
		if relay {
			name = "relay"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, peer := pipe(t, expect.WithTerminalFilter())
			const suffix = "\x1b[31mreporX\bt\x1b[0m\n"
			peer.say("\x1b[32mready>" + suffix)
			if r, err := s.Expect(t.Context(), []expect.Case{lit("ready", "ready>")}); err != nil || r.Before != "" {
				t.Fatalf("first match: before=%q err=%v", r.Before, err)
			}
			var out bytes.Buffer
			cases := []expect.Case{lit("newline", "\n")}
			if err := forwardPending(t.Context(), s, &out, cases, relay); err != nil || out.String() != suffix {
				t.Fatalf("handed off %q, want %q, err=%v", out.String(), suffix, err)
			}
		})
	}
}

func TestTerminalFilter_FilteredHandoff(t *testing.T) {
	t.Parallel()
	s, peer := pipe(t, expect.WithTerminalFilter())
	const prefix = "ready>\x1b["
	peer.say(prefix)
	var out bytes.Buffer
	if err := forwardPending(t.Context(), s, &out, []expect.Case{lit("escape start", prefix)}, false); err != nil || out.String() != prefix {
		t.Fatalf("raw phase forwarded %q, err=%v", out.String(), err)
	}
	peer.say("31mvalue\x1b[0m\n")
	if r, err := s.Expect(t.Context(), []expect.Case{lit("value", "value")}); err != nil || r.Before != "" {
		t.Fatalf("filtered phase returned before=%q err=%v", r.Before, err)
	}
}

func TestTerminalFilter_BufferLimitCountsRawInput(t *testing.T) {
	t.Parallel()
	for _, discard := range []bool{false, true} {
		name := "retain"
		if discard {
			name = "full buffer case"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, peer := pipe(t, expect.WithTerminalFilter(), expect.WithBufferLimit(8))
				const control = "\x1b]0;window title\x07"
				peer.say(control)
				synctest.Wait()
				if r, err := s.Poll(t.Context(), nil); !errors.Is(err, expect.ErrBufferLimit) || r.Before != "" {
					t.Fatalf("pending terminal text %q, err=%v", r.Before, err)
				}
				want := control + "end\n"
				if discard {
					if _, err := s.Poll(t.Context(), []expect.Case{{Pattern: expect.FullBuffer()}}); err != nil {
						t.Fatal(err)
					}
					want = "end\n"
				}
				peer.say("end\n")
				var out bytes.Buffer
				if err := forwardPending(t.Context(), s, &out, []expect.Case{lit("end", "end\n")}, false); err != nil || out.String() != want {
					t.Fatalf("got %q, want %q, err=%v", out.String(), want, err)
				}
			})
		})
	}
}

// TestCharset_GB18030 plays a device that speaks GB18030: a Chinese
// confirmation split inside a character is matched and answered, Chinese
// text is sent encoded, and the tap sees UTF-8 in both directions.
func TestCharset_GB18030(t *testing.T) {
	t.Parallel()
	gb := func(s string) []byte {
		b, err := simplifiedchinese.GB18030.NewEncoder().Bytes([]byte(s))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var tap memoryTap
	s, p := pipe(t, expect.WithCharset(simplifiedchinese.GB18030), expect.WithTap(&tap))
	question := gb("确认清除接口配置吗？[Y/N]:")
	go func() {
		_, _ = p.conn.Write(question[:3]) // splits the second character
		_, _ = p.conn.Write(question[3:])
		p.hear("Y\n")
		_, _ = p.conn.Write(gb("\r\n成功\r\n<H3C>"))
		p.hear(string(gb("description 上联核心\n")))
		_, _ = p.conn.Write([]byte("<H3C>"))
	}()
	r, err := s.Expect(t.Context(), []expect.Case{
		{Name: "confirm", Pattern: expect.Literal("确认清除"), Handler: expect.ReplyLineThenContinue("Y")},
		{Name: "prompt", Pattern: expect.Literal("<H3C>")},
	})
	if err != nil || r.Before != "接口配置吗？[Y/N]:\r\n成功\r\n" {
		t.Fatalf("got %q, %v", r.Before, err)
	}
	if _, err := s.Exchange(t.Context(), "description 上联核心", []expect.Case{{Pattern: expect.Literal("<H3C>")}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got, want := tap.received.String(), "确认清除接口配置吗？[Y/N]:\r\n成功\r\n<H3C><H3C>"; got != want {
		t.Fatalf("tap received %q, want %q", got, want)
	}
	if got, want := tap.sent.String(), "Y\ndescription 上联核心\n"; got != want {
		t.Fatalf("tap sent %q, want %q", got, want)
	}
}

func TestCharset_Unencodable(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t, expect.WithCharset(simplifiedchinese.GBK))
	if _, err := s.Send(t.Context(), "emoji 😀"); !errors.Is(err, expect.ErrUnencodable) {
		t.Fatalf("got %v, want ErrUnencodable", err)
	}
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()
	if _, err := expect.NewSession(local, expect.WithCharset(nil)); !errors.As(err, new(*expect.ConfigError)) {
		t.Fatalf("nil charset: %v", err)
	}
}

// TestSettle_PromptInOutput cuts the output right after a prompt-like
// string: the Settle prompt must wait for the real prompt.
func TestSettle_PromptInOutput(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		go func() {
			_, _ = io.WriteString(p.conn, "interface GE1\r\n description to core#")
			time.Sleep(20 * time.Millisecond) // the next chunk arrives within Settle
			_, _ = io.WriteString(p.conn, "1 uplink\r\n#\r\nreturn\r\ncore#")
		}()
		prompt := expect.Case{Name: "prompt", Pattern: expect.MustCompile(`[\w.-]+#\s*$`), Settle: 100 * time.Millisecond}
		start := time.Now()
		r, err := s.Expect(t.Context(), []expect.Case{prompt})
		if err != nil {
			t.Fatal(err)
		}
		if r.Match != "core#" || r.Before != "interface GE1\r\n description to core#1 uplink\r\n#\r\nreturn\r\n" {
			t.Fatalf("before %q match %q", r.Before, r.Match)
		}
		if d := time.Since(start); d != 120*time.Millisecond {
			t.Fatalf("fired after %v, want the last chunk plus Settle", d)
		}
	})
}

// TestSettle_WithoutSettleFiresEarly documents the failure Settle fixes.
func TestSettle_WithoutSettleFiresEarly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		go func() {
			_, _ = io.WriteString(p.conn, " description to core#")
			time.Sleep(20 * time.Millisecond)
			_, _ = io.WriteString(p.conn, "1 uplink\r\ncore#")
		}()
		r, err := s.Expect(t.Context(), []expect.Case{{Pattern: expect.MustCompile(`[\w.-]+#\s*$`)}})
		if err != nil || r.Match != "core#" || r.Before != " description to " {
			t.Fatalf("before %q match %q, %v", r.Before, r.Match, err)
		}
		_, _ = s.Expect(t.Context(), []expect.Case{lit("rest", "core#")})
	})
}

// TestSettle_EndOfInputConfirms checks that EOF confirms at once and that
// Poll does not wait.
func TestSettle_EndOfInputConfirms(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		go func() {
			_, _ = io.WriteString(p.conn, "bye\r\nr1#")
			_ = p.conn.Close()
		}()
		prompt := expect.Case{Pattern: expect.Literal("r1#"), Settle: time.Hour}
		start := time.Now()
		if _, err := s.Expect(t.Context(), []expect.Case{prompt}); err != nil || time.Since(start) != 0 {
			t.Fatalf("%v after %v", err, time.Since(start))
		}
	})
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		p.say("r1#")
		synctest.Wait()
		if _, err := s.Poll(t.Context(), []expect.Case{{Pattern: expect.Literal("r1#"), Settle: time.Hour}}); err != nil {
			t.Fatalf("Poll waited for Settle: %v", err)
		}
	})
}

func TestSettle_Rejected(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	for _, c := range []expect.Case{{Pattern: expect.EOF(), Settle: time.Second}, {Pattern: expect.Literal("x"), Settle: -1}} {
		if _, err := s.Poll(t.Context(), []expect.Case{c}); !errors.As(err, new(*expect.ConfigError)) {
			t.Errorf("accepted: %v", err)
		}
	}
}

// TestSettle_Group settles a prompt on one member while another is quiet.
func TestSettle_Group(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, _ := pipe(t)
		b, pb := pipe(t)
		g, err := expect.NewGroup(a, b)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			_, _ = io.WriteString(pb.conn, "standby#")
			time.Sleep(10 * time.Millisecond)
			_, _ = io.WriteString(pb.conn, "1\r\nsb#")
		}()
		start := time.Now()
		m, r, err := g.Expect(t.Context(), []expect.Case{{Pattern: expect.MustCompile(`\w+#$`), Settle: 50 * time.Millisecond}})
		if err != nil || m != b || r.Match != "sb#" || time.Since(start) != 60*time.Millisecond {
			t.Fatalf("member %v match %q after %v: %v", m == b, r.Match, time.Since(start), err)
		}
	})
}

// TestEcho_StaleOutput leaves late output and a prompt of the previous
// command pending: without WithEcho the Exchange would return them as the
// answer to the new command.
func TestEcho_StaleOutput(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		prompt := []expect.Case{{Name: "prompt", Pattern: expect.Literal("r1#"), Omit: true}}
		_, _ = io.WriteString(p.conn, "late output of the previous command\r\nr1#")
		synctest.Wait() // the read pump has queued it
		go func() {
			p.hear("show clock\n")
			_, _ = io.WriteString(p.conn, "show clock\r\n10:00:00 CST\r\nr1#")
		}()
		r, err := s.Exchange(t.Context(), "show clock", prompt, expect.WithEcho())
		if err != nil {
			t.Fatal(err)
		}
		if r.Output != "\r\n10:00:00 CST\r\n" {
			t.Fatalf("output %q", r.Output)
		}
	})
}

// TestEcho_RetryAfterTimeout retries a command whose first echo is still
// pending: the stale echo must not satisfy the retry.
func TestEcho_RetryAfterTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		prompt := []expect.Case{{Name: "prompt", Pattern: expect.Literal("r1#"), Omit: true}}
		go func() {
			p.hear("show run\n")
			_, _ = io.WriteString(p.conn, "show run\r\nBuilding configuration...")
			p.hear("show run\n")
			_, _ = io.WriteString(p.conn, "\r\nhostname r1\r\nr1#show run\r\nhostname r1\r\nr1#")
		}()
		if _, err := s.Exchange(t.Context(), "show run", prompt, expect.WithEcho(), expect.WithTimeout(time.Second)); !errors.Is(err, expect.ErrTimeout) {
			t.Fatalf("first try: %v", err)
		}
		r, err := s.Exchange(t.Context(), "show run", prompt, expect.WithEcho(), expect.WithTimeout(time.Second))
		if err != nil || r.Output != "\r\nhostname r1\r\n" {
			t.Fatalf("retry: %q, %v", r.Output, err)
		}
	})
}

func TestEcho_Missing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		go func() {
			p.hear("secret\n")
			_, _ = io.WriteString(p.conn, "\r\nr1#")
		}()
		r, err := s.Exchange(t.Context(), "secret", []expect.Case{lit("prompt", "r1#")}, expect.WithEcho(), expect.WithTimeout(time.Second))
		if !errors.Is(err, expect.ErrNoEcho) || !errors.Is(err, expect.ErrTimeout) || !r.Sent || r.Written != len("secret\n") {
			t.Fatalf("missing echo: sent=%t written=%d err=%v", r.Sent, r.Written, err)
		}
	})
}

// TestDrain discards a burst of late output once the peer is quiet, and
// times out on a peer that never is.
func TestDrain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		go func() {
			for range 3 {
				_, _ = io.WriteString(p.conn, "syslog line\r\n")
				time.Sleep(50 * time.Millisecond)
			}
		}()
		r, err := s.Drain(t.Context(), 200*time.Millisecond)
		if err != nil || r.Before != strings.Repeat("syslog line\r\n", 3) {
			t.Fatalf("drained %q, %v", r.Before, err)
		}
		if r, _ := s.Poll(t.Context(), nil); r.Before != "" {
			t.Fatalf("left %q", r.Before)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				if _, err := io.WriteString(p.conn, "."); err != nil {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
		_, err = s.Drain(t.Context(), 100*time.Millisecond, expect.WithTimeout(time.Second))
		_ = p.conn.Close()
		<-done
		if !errors.Is(err, expect.ErrTimeout) {
			t.Fatalf("chatty peer: %v", err)
		}
		if _, err := s.Drain(t.Context(), 0); !errors.As(err, new(*expect.ConfigError)) {
			t.Fatalf("zero quiet: %v", err)
		}
	})
}

// TestEchoWait_Degrades checks that a device that does not echo delays an
// Exchange by the echo wait instead of failing it, and that a stale prompt
// pending at the send is still discarded.
func TestEchoWait_Degrades(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		prompt := []expect.Case{{Name: "prompt", Pattern: expect.Literal("r1#"), Omit: true}}
		_, _ = io.WriteString(p.conn, "stale r1#")
		synctest.Wait() // the read pump has queued it
		go func() {
			p.hear("show clock\n")
			_, _ = io.WriteString(p.conn, "\r\n10:00:00 CST\r\nr1#") // redrawn, no echo
		}()
		start := time.Now()
		r, err := s.Exchange(t.Context(), "show clock", prompt, expect.WithEchoWait(200*time.Millisecond), expect.WithTimeout(time.Minute))
		if err != nil || r.Output != "\r\n10:00:00 CST\r\n" {
			t.Fatalf("output %q, %v", r.Output, err)
		}
		if d := time.Since(start); d != 200*time.Millisecond {
			t.Fatalf("took %v, want the echo wait", d)
		}
	})
}

func TestEchoWait_Synchronizes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		prompt := []expect.Case{{Name: "prompt", Pattern: expect.Literal("r1#"), Omit: true}}
		go func() {
			p.hear("show clock\n")
			_, _ = io.WriteString(p.conn, "late r1#show clock\r\n10:00:00 CST\r\nr1#")
		}()
		r, err := s.Exchange(t.Context(), "show clock", prompt, expect.WithEchoWait(time.Second))
		if err != nil || r.Output != "\r\n10:00:00 CST\r\n" {
			t.Fatalf("output %q, %v", r.Output, err)
		}
		if _, err := s.Exchange(t.Context(), "x", prompt, expect.WithEchoWait(0)); !errors.As(err, new(*expect.ConfigError)) {
			t.Fatalf("zero wait: %v", err)
		}
	})
}

func TestDrain_Output(t *testing.T) {
	t.Parallel()
	stop := errors.New("stop")
	keepGoing := func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		return expect.Continue, nil
	}
	fail := func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		return expect.Return, stop
	}
	for _, tt := range []struct {
		name                           string
		handler                        expect.Handler
		limit                          int
		eof                            bool
		err                            error
		before, match, output, pending string
	}{
		{"returning rule", nil, 0, false, nil, "abc", "#", "abc#", "tail"},
		{"failed handler", fail, 0, false, stop, "tail", "", "abc#", "tail"},
		{"rule crosses limit", keepGoing, 2, false, expect.ErrOutputLimit, "tail", "", "ab", "tail"},
		{"quiet", keepGoing, 0, false, nil, "tail", "", "abc#tail", ""},
		{"end of input", keepGoing, 8, true, io.EOF, "tail", "", "abc#tail", ""},
		{"tail crosses limit", keepGoing, 6, false, expect.ErrOutputLimit, "", "", "abc#ta", ""},
		{"tail crosses limit at EOF", keepGoing, 6, true, expect.ErrOutputLimit, "", "", "abc#ta", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				p.say("abc#tail")
				synctest.Wait()
				if tt.eof {
					_ = p.conn.Close()
					<-s.Done()
				}
				rule := lit("prompt", "#")
				rule.Handler = tt.handler
				opt := expect.WithOutput()
				if tt.limit > 0 {
					opt = expect.WithOutputLimit(tt.limit)
				}
				r, err := s.Drain(t.Context(), time.Second, expect.WithRules(rule), opt)
				if tt.eof && !errors.Is(err, io.EOF) {
					t.Fatalf("lost end of input: %v", err)
				}
				if !errors.Is(err, tt.err) || r.Before != tt.before || r.Match != tt.match || r.Output != tt.output {
					t.Fatalf("before %q, match %q, output %q, err %v", r.Before, r.Match, r.Output, err)
				}
				if next, _ := s.Poll(t.Context(), nil); next.Before != tt.pending {
					t.Fatalf("pending %q, want %q", next.Before, tt.pending)
				}
			})
		})
	}
}

func TestDrain_OverflowAtEOF(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithBufferLimit(4))
		if _, err := io.WriteString(p.conn, "12345"); err != nil {
			t.Fatal(err)
		}
		_ = p.conn.Close()
		synctest.Wait()
		if r, err := s.Drain(t.Context(), time.Second); !errors.Is(err, expect.ErrBufferLimit) || r.Before != "12345" {
			t.Fatalf("drain %+v: %v", r, err)
		}
		if r, err := s.Poll(t.Context(), []expect.Case{lit("retained", "12345")}); err != nil || r.Match != "12345" {
			t.Fatalf("pending %+v: %v", r, err)
		}
	})
}

func TestEcho_IgnoresEarlierRule(t *testing.T) {
	t.Parallel()
	s, p := pipe(t, expect.WithLineEnding("\n"), expect.WithBefore(lit("stale", "old")))
	go func() { p.hear("show\n"); p.say("old#show\r\nfresh#") }()
	r, err := s.Exchange(t.Context(), "show", []expect.Case{lit("prompt", "#")}, expect.WithEcho())
	if err != nil || r.Before != "\r\nfresh" {
		t.Fatalf("after echo %+v: %v", r, err)
	}
}

func TestExchangeEchoOptionOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		first, last expect.MatchOption
		required    bool
	}{
		{"required", expect.WithEchoWait(time.Millisecond), expect.WithEcho(), true},
		{"optional", expect.WithEcho(), expect.WithEchoWait(time.Millisecond), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, p := pipe(t)
				go func() {
					p.hear("show\n")
					_, _ = io.WriteString(p.conn, "old#")
				}()
				r, err := s.Exchange(t.Context(), "show", []expect.Case{lit("prompt", "#")}, tc.first, tc.last, expect.WithTimeout(time.Second))
				if !r.Sent || r.Written != len("show\n") {
					t.Fatalf("missing write receipt: %v", err)
				}
				if tc.required {
					if !errors.Is(err, expect.ErrNoEcho) || !errors.Is(err, expect.ErrTimeout) || r.Before != "old#" {
						t.Fatalf("required echo: %v, pending %q", err, r.Before)
					}
				} else if err != nil || r.Output != "old#" {
					t.Fatalf("optional echo: %v, output %q", err, r.Output)
				}
			})
		})
	}
}

func TestSettle_SplitRuneAfterPrompt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithTerminalFilter())
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.hear("show\n")
			_, _ = io.WriteString(p.conn, "r1#\xe4")
			time.Sleep(100 * time.Millisecond)
			_, _ = io.WriteString(p.conn, "\xbd\xa0\r\nr1#")
		}()
		prompt := expect.Case{Pattern: expect.MustCompile("(?m)^r1#$"), Settle: 50 * time.Millisecond}
		r, err := s.Exchange(t.Context(), "show", []expect.Case{prompt}, expect.WithTimeout(time.Second))
		<-done
		if err != nil || r.Output != "r1#你\r\nr1#" || r.Match != "r1#" {
			t.Fatalf("premature prompt: %q, %v", r.Output, err)
		}
	})
}

func TestSettle_RawLiteral(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		const raw = "ready\xe9"
		p.say(raw)
		prompt := expect.Case{Pattern: expect.Literal(raw), Settle: 20 * time.Millisecond}
		r, err := s.Expect(t.Context(), []expect.Case{prompt}, expect.WithTimeout(time.Second))
		if err != nil || r.Match != raw {
			t.Fatalf("raw prompt: %q, %v", r.Match, err)
		}
	})
}
