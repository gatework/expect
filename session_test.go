package expect_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
	"golang.org/x/text/encoding"

	"github.com/gatework/expect"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// peer is the device side of a net.Pipe.
type peer struct {
	t    testing.TB
	conn net.Conn
}

func pipe(tb testing.TB, opts ...expect.SessionOption) (*expect.Session, *peer) {
	tb.Helper()
	local, remote := net.Pipe()
	s, err := expect.NewSession(local, opts...)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = s.Close(); _ = remote.Close() })
	return s, &peer{t: tb, conn: remote}
}

// say writes text from the device in the background.
func (p *peer) say(text string) {
	go func() { _, _ = p.conn.Write([]byte(text)) }()
}

// hear reads exactly len(want) bytes and checks them.
func (p *peer) hear(want string) {
	p.t.Helper()
	b := make([]byte, len(want))
	if _, err := io.ReadFull(p.conn, b); err != nil {
		p.t.Fatalf("peer read: %v", err)
	}
	if string(b) != want {
		p.t.Fatalf("peer heard %q, want %q", b, want)
	}
}

func lit(name, text string) expect.Case {
	return expect.Case{Name: name, Pattern: expect.Literal(text)}
}

func TestSession_ReadBufferBoundaries(t *testing.T) {
	t.Parallel()
	s, p := pipe(t, expect.WithRemoveNulls(true), expect.WithStripParity(true), expect.WithTerminalFilter())
	const lines = 24000
	wire := strings.Repeat("\xc1\x00BC\x1b[32mdefghijklmnopqrs\x1b[0m!\b\r\n", lines)
	want := strings.Repeat("ABCdefghijklmnopqrs\r\n", lines)
	p.say(wire + "ready#")
	r, err := s.Expect(t.Context(), []expect.Case{lit("ready", "ready#")})
	if err != nil || r.Before != want || r.Match != "ready#" {
		t.Fatalf("received %d/%d bytes before the prompt, err = %v", len(r.Before), len(want), err)
	}
}

func TestSession_Busy(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	p.say("x")
	inside, release := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		_, _ = s.Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("x"), Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			close(inside)
			<-release
			return expect.Return, nil
		}}})
	})
	<-inside
	if _, err := s.Poll(t.Context(), []expect.Case{lit("x", "x")}); !errors.Is(err, expect.ErrBusy) {
		t.Fatalf("second receiver: %v", err)
	}
	close(release)
	wg.Wait()
}

func TestSession_SetRules(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	if err := s.SetRules([]expect.Case{{Name: "pager", Pattern: expect.Literal("--More--"), Limit: expect.Unlimited, Handler: expect.ReplyThenContinue(" ")}}, nil); err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = p.conn.Write([]byte("a\n--More--"))
		p.hear(" ")
		_, _ = p.conn.Write([]byte("b\nrouter#"))
	}()
	r, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "router#")}, expect.WithTimeout(time.Second))
	if err != nil || r.Before != "b\n" {
		t.Fatalf("got %+v, %v", r, err)
	}
	before, _ := s.Rules()
	if len(before) != 1 || before[0].Name != "pager" {
		t.Fatalf("rules %v", before)
	}
}

func TestSession_RuleSnapshots(t *testing.T) {
	t.Parallel()
	// Reuse the same scratch slice to build three independent options.
	cases := []expect.Case{lit("before", "!")}
	before := expect.WithBefore(cases...)
	cases[0] = lit("after", "#")
	after := expect.WithAfter(cases...)
	cases[0] = lit("call", "?")
	call := expect.WithRules(cases...)
	clear(cases)

	for range 2 {
		s, p := pipe(t, before, after)
		p.say("!?#")
		for _, want := range []expect.RuleScope{expect.ScopeBefore, expect.ScopeCall, expect.ScopeAfter} {
			r, err := s.Expect(t.Context(), nil, call)
			if err != nil || r.Scope != want || r.Before != "" {
				t.Fatalf("got %v, %v, want %s", r, err, want)
			}
		}
	}
}

func TestWithObserver_Snapshot(t *testing.T) {
	t.Parallel()
	opened := false
	observers := []expect.Observer{func(ev expect.Event) {
		if ev.Op == expect.OpOpen {
			opened = true
		}
	}}
	opt := expect.WithObserver(observers...)
	clear(observers)
	pipe(t, opt)
	if !opened {
		t.Fatal("original observer missed the open event")
	}
}

func TestSession_SetRulesResetsLimit(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	rules := []expect.Case{lit("once", "!")}
	rules[0].Handler = func(_ context.Context, s *expect.Session, _ expect.Result) (expect.Action, error) {
		before, after := s.Rules()
		err := s.SetRules(before, after)
		clear(before)
		return expect.Continue, err
	}
	if err := s.SetRules(rules, nil); err != nil {
		t.Fatal(err)
	}
	clear(rules)
	p.say("!!#")
	r, err := s.Expect(t.Context(), []expect.Case{lit("end", "#")})
	if err != nil || r.Before != "" || r.Match != "#" {
		t.Fatalf("reinstalling the rule returned %v, %v", r, err)
	}
}

func TestSession_ConcurrentRules(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	var wg sync.WaitGroup
	for _, name := range []string{"one", "two"} {
		wg.Go(func() {
			rules := []expect.Case{lit(name, "!")}
			for range 100 {
				if err := s.SetRules(rules, rules); err != nil {
					t.Error(err)
					return
				}
				before, after := s.Rules()
				if len(before) != 1 || len(after) != 1 || before[0].Name != after[0].Name {
					t.Errorf("inconsistent rules %v, %v", before, after)
					return
				}
				clear(before)
				clear(after)
			}
		})
	}
	wg.Wait()
}

func TestSession_CloseInterruptsExpect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, _ := pipe(t)
		errc := make(chan error, 1)
		go func() {
			_, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(0))
			errc <- err
		}()
		synctest.Wait()
		if _, err := s.Poll(t.Context(), nil); !errors.Is(err, expect.ErrBusy) {
			t.Fatalf("Expect did not take the receive slot: %v", err)
		}
		first := s.Close()
		if err := <-errc; !errors.Is(err, expect.ErrClosed) {
			t.Fatalf("Expect after Close: %v", err)
		}
		if second := s.Close(); !errors.Is(second, first) {
			t.Fatalf("Close not idempotent: %v then %v", first, second)
		}
		if _, err := s.Send(t.Context(), "x"); !errors.Is(err, expect.ErrClosed) {
			t.Fatalf("Send after Close: %v", err)
		}
	})
}

func TestSession_WriteErrorRetires(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, _ := pipe(t, expect.WithWriteTimeout(time.Second))
		_, err := s.Send(t.Context(), "nobody reads this")
		var we *expect.WriteError
		if !errors.As(err, &we) || we.Written != 0 {
			t.Fatalf("err = %v", err)
		}
		if _, err := s.Send(t.Context(), "x"); !errors.Is(err, expect.ErrClosed) {
			t.Fatalf("session not retired: %v", err)
		}
	})
}

func TestSession_SendVariants(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		go p.hear("abcd")
		start := time.Now()
		if n, err := s.SendSlow(t.Context(), "abcd", 2, time.Second); err != nil || n != 4 {
			t.Fatalf("SendSlow %d %v", n, err)
		}
		if time.Since(start) != time.Second {
			t.Fatalf("SendSlow took %v", time.Since(start))
		}
		go p.hear("\x00\x00")
		if n, err := s.SendNull(t.Context(), 2); err != nil || n != 2 {
			t.Fatalf("SendNull %d %v", n, err)
		}
		if err := s.SendBreak(t.Context(), time.Millisecond); !errors.Is(err, expect.ErrBreakUnsupported) {
			t.Fatalf("SendBreak %v", err)
		}
	})
}

func TestNewSession_Validates(t *testing.T) {
	t.Parallel()
	if _, err := expect.NewSession(nil); err == nil {
		t.Fatal("nil transport accepted")
	}
	var nilConn *net.TCPConn
	if _, err := expect.NewSession(nilConn); err == nil {
		t.Fatal("typed nil transport accepted")
	}
	local, remote := net.Pipe()
	defer remote.Close()
	defer local.Close()
	if _, err := expect.NewSession(local, expect.WithBufferLimit(0)); err == nil {
		t.Fatal("zero buffer limit accepted")
	}
	type wrappedEncoding struct{ encoding.Encoding }
	var charset *wrappedEncoding
	if _, err := expect.NewSession(local, expect.WithCharset(charset)); err == nil {
		t.Fatal("typed nil charset accepted")
	}
	s, _ := pipe(t)
	if _, err := s.Expect(t.Context(), []expect.Case{{Pattern: expect.Glob("[ab")}}); !errors.Is(err, expect.ErrInvalidPattern) {
		t.Fatalf("bad glob: %v", err)
	}
	if _, err := expect.Compile("a*"); !errors.Is(err, expect.ErrEmptyMatch) {
		t.Fatalf("empty regexp: %v", err)
	}
}

// memoryTap is read only after Close has flushed both directions.
type memoryTap struct {
	received, sent strings.Builder
}

func (m *memoryTap) Received(p []byte) error {
	_, err := m.received.Write(p)
	return err
}

func (m *memoryTap) Sent(p []byte) error {
	_, err := m.sent.Write(p)
	return err
}

func TestSession_TapRedacted(t *testing.T) {
	t.Parallel()
	var tap memoryTap
	s, p := pipe(t, expect.WithTap(&tap), expect.WithLineEnding("\r"))
	if err := s.Redact("s3cret"); err != nil {
		t.Fatal(err)
	}
	if err := s.RedactPattern(regexp.MustCompile(`community (\S+)`)); err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = p.conn.Write([]byte("Password:"))
		p.hear("s3cret\r")
		_, _ = p.conn.Write([]byte("\r\nsnmp-agent community public\r\nrouter#"))
	}()
	result, err := s.Expect(t.Context(), []expect.Case{
		{Name: "password", Pattern: expect.Literal("Password:"), Handler: expect.Then(expect.ReplyLine("s3cret"))},
		lit("prompt", "router#"),
	}, expect.WithTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if result.Before != "\r\nsnmp-agent community public\r\n" {
		t.Error("tap changed raw match input")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got, want := tap.sent.String(), expect.Mask+"\r"; got != want {
		t.Error("tap did not mask the sent password or preserve the line ending")
	}
	if got, want := tap.received.String(), "Password:\r\nsnmp-agent community "+expect.Mask+"\r\nrouter#"; got != want {
		t.Error("tap did not mask the received community or preserve the surrounding text")
	}
}

func TestNewSession_IgnoresRecordingEnvironment(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("EXPECT_RECORD_DIR", home)
	t.Setenv("EXPECT_RECORD", "on")
	t.Setenv("EXPECT_RECORD_MAX_AGE", "1h")
	const day = "2000-01-01"
	if err := os.Mkdir(filepath.Join(home, day), 0o700); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(home, day, "sw1_123456_abcdef.log")
	if err := os.WriteFile(old, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Neither a valid legacy configuration nor an invalid one should affect a session.
	for _, formats := range []string{"log,cast", "unknown"} {
		t.Setenv("EXPECT_RECORD_FORMATS", formats)
		s, p := pipe(t)
		p.say("ready#")
		if _, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "ready#")}); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(home)
	if err != nil || len(entries) != 1 || entries[0].Name() != day {
		t.Fatalf("unexpected home directory contents %v, err %v", entries, err)
	}
	if data, err := os.ReadFile(old); err != nil || string(data) != "existing" {
		t.Fatalf("existing file changed or removed, err %v", err)
	}
}
