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
	"github.com/gatework/expect/record"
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
	s, err := expect.NewSession(local, append([]expect.SessionOption{expect.WithoutRecording()}, opts...)...)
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

func TestSession_CloseInterruptsExpect(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	errc := make(chan error, 1)
	go func() {
		_, err := s.Expect(context.Background(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(0))
		errc <- err
	}()
	time.Sleep(10 * time.Millisecond)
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

func TestSession_TranscriptRedacted(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	rec, err := record.New(record.Config{Enabled: true, Dir: dir, Formats: []record.Format{record.FormatLog, record.FormatJSONL}})
	if err != nil {
		t.Fatal(err)
	}
	s, p := pipe(t, expect.WithRecorder(rec), expect.WithLabel("10.0.0.1"), expect.WithLineEnding("\r"))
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
	if _, err := s.Expect(t.Context(), []expect.Case{
		{Name: "password", Pattern: expect.Literal("Password:"), Handler: expect.Then(expect.ReplyLine("s3cret"))},
		lit("prompt", "router#"),
	}, expect.WithTimeout(time.Second)); err != nil {
		t.Fatal(err)
	}
	paths := s.Transcript()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, path := range paths {
		if filepath.Dir(filepath.Dir(path)) != dir {
			t.Fatalf("transcript %s outside %s", path, dir)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		all.Write(b)
	}
	text := all.String()
	for _, leak := range []string{"s3cret", "public"} {
		if strings.Contains(text, leak) {
			t.Fatalf("transcript leaks %q:\n%s", leak, text)
		}
	}
	for _, want := range []string{">> ******", "community ******", `"case":"password"`, `"op":"close"`} {
		if !strings.Contains(text, want) {
			t.Errorf("transcript lacks %q:\n%s", want, text)
		}
	}
}

func TestNewSession_RecordsByDefault(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("EXPECT_RECORD_DIR", "")
	t.Setenv("EXPECT_RECORD", "")
	local, remote := net.Pipe()
	defer remote.Close()
	s, err := expect.NewSession(local, expect.WithLabel("sw1"))
	if err != nil {
		t.Fatal(err)
	}
	paths := s.Transcript()
	_ = s.Close()
	if len(paths) != 2 || !strings.HasPrefix(paths[0], filepath.Join(home, ".local", "share", "gatework", "expect")) {
		t.Fatalf("default transcript %v", paths)
	}
	t.Setenv("EXPECT_RECORD", "off")
	s, err = expect.NewSession(local)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if len(s.Transcript()) != 0 {
		t.Fatalf("EXPECT_RECORD=off still records %v", s.Transcript())
	}
}
