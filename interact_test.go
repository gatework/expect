package expect_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

type failingInputClose struct {
	io.Reader
	err error
}

func (in failingInputClose) Close() error { return in.err }

func TestInteract_InputCloseError(t *testing.T) {
	t.Parallel()
	readErr := privateIOError("private input read failure")
	closeErr := errors.New("private input details")
	for _, tt := range []struct {
		name string
		read error
	}{
		{"clean EOF", io.EOF},
		{"read failure", readErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, _ := pipe(t)
			in := failingInputClose{iotest.ErrReader(tt.read), closeErr}
			err := s.Interact(t.Context(), in, io.Discard)
			if !errors.Is(err, closeErr) || strings.Contains(err.Error(), closeErr.Error()) {
				t.Fatalf("close error missing or exposed: %v", err)
			}
			if errors.Is(tt.read, readErr) != errors.Is(err, readErr) || strings.Contains(err.Error(), readErr.Error()) {
				t.Fatalf("read failure changed: %v", err)
			}
		})
	}
}

func TestInteract_MatchOptions(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		in, keys := io.Pipe()
		defer keys.Close()
		p.say("old:abc")
		synctest.Wait()
		var hit string
		cases := []expect.Case{lit("outside window", "old"), lit("declared first", "c"), lit("earliest", "a")}
		for i := range cases {
			cases[i].Handler = func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
				hit = r.Name
				return expect.Return, nil
			}
		}
		cases[1].Sessions = []*expect.Session{s}
		match := []expect.MatchOption{expect.WithSearchWindow(3), expect.WithMatchOrder(expect.Declaration)}
		outputCases := expect.WithInteractOutputCases(cases...)
		opts := expect.WithInteractMatchOptions(match...)
		clear(cases[1].Sessions)
		clear(cases)
		clear(match)
		err := s.Interact(t.Context(), in, io.Discard, outputCases, opts)
		if err != nil || hit != "declared first" {
			t.Fatalf("matched %q, err=%v", hit, err)
		}
	})
}

func TestInteract_RejectsEmptyInputMatch(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	cases := []expect.Case{{Pattern: expect.MustCompile(`\b`)}}
	opt := expect.WithInteractInputCases(cases...)
	clear(cases)
	err := s.Interact(t.Context(), io.NopCloser(strings.NewReader("key")), io.Discard, opt)
	if !errors.Is(err, expect.ErrEmptyMatch) {
		t.Fatalf("zero-width input match: %v", err)
	}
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

func TestSession_InteractKeepsUnforwardedOverflow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithBufferLimit(8))
		const body = "before takeover"
		p.say(body)
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		in, keys := io.Pipe()
		defer keys.Close()
		if err := s.Interact(ctx, in, io.Discard, expect.WithInteractOutputForward(false)); !errors.Is(err, expect.ErrBufferLimit) {
			t.Fatalf("interact returned %v", err)
		}
		if r, err := s.Poll(t.Context(), []expect.Case{{Pattern: expect.FullBuffer()}}); err != nil || r.Before != body {
			t.Fatalf("next receive: pending=%q err=%v", r.Before, err)
		}
	})
}

func TestSession_InteractResumesAfterForwardingOverflow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithBufferLimit(8))
		body := strings.Repeat("x", 64)
		p.say(body)
		synctest.Wait()
		if _, err := s.Poll(t.Context(), nil); !errors.Is(err, expect.ErrBufferLimit) {
			t.Fatalf("initial poll: %v", err)
		}
		p.say("END")
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var out bytes.Buffer
		if err := forwardPending(ctx, s, &out, []expect.Case{lit("end", "END")}, false); err != nil || out.String() != body+"END" {
			t.Fatalf("interaction forwarded %d bytes, err=%v", out.Len(), err)
		}
	})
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

func TestInteract_InputDuringHandler(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, _ := pipe(t)
		in, keys := io.Pipe()
		defer keys.Close()
		start := lit("start", "go")
		start.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			_, err := io.WriteString(keys, "b")
			time.Sleep(20 * time.Millisecond)
			return expect.Continue, err
		}
		go func() { _, _ = io.WriteString(keys, "goa") }()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := s.Interact(ctx, in, io.Discard, expect.WithInteractInputTimeout(10*time.Millisecond),
			expect.WithInteractInputCases(start, lit("macro", "ab")))
		if err != nil || s.Stats().Sent != 0 {
			t.Fatalf("macro split by idle timeout, sent %d bytes, err=%v", s.Stats().Sent, err)
		}
	})
}

func TestInteract_LocalCaptures(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	go func() { _, _ = io.Copy(io.Discard, p.conn) }()
	var got expect.Result
	c := expect.Case{
		Pattern: expect.MustCompile("A(?P<num>[0-9]+)(x)?"),
		Handler: func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
			got = r
			return expect.Return, nil
		},
	}
	in := io.NopCloser(strings.NewReader("prefix=A42"))
	if err := s.Interact(t.Context(), in, io.Discard, expect.WithInteractInputCases(c)); err != nil {
		t.Fatal(err)
	}
	if capture, ok := got.Capture("num"); !ok || capture.Text != "42" || got.Buffer() != "A42" || got.Source != expect.SourceLocal {
		t.Fatalf("result %v, capture %v", got, capture)
	}
	if start, end, ok := got.Indices(1); !ok || start != 1 || end != 3 {
		t.Fatalf("group 1: %d %d %v", start, end, ok)
	}
	if _, _, ok := got.Indices(2); ok {
		t.Fatal("matched optional group")
	}
}

type abnormalInput struct{ kind expect.CallbackFailure }

func (in abnormalInput) Read([]byte) (int, error) {
	if in.kind == expect.CallbackPanicked {
		panic("sensitive value")
	}
	runtime.Goexit()
	return 0, io.EOF
}

func TestInteract_AbnormalInput(t *testing.T) {
	t.Parallel()
	for _, kind := range []expect.CallbackFailure{expect.CallbackExited, expect.CallbackPanicked} {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			s, _ := pipe(t)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := s.Interact(ctx, io.NopCloser(abnormalInput{kind}), io.Discard)
			ce, ok := errors.AsType[*expect.CallbackError](err)
			if !ok || ce.Kind != kind || strings.Contains(err.Error(), "sensitive value") {
				t.Fatalf("Interact=%v", err)
			}
		})
	}
}

func TestInteract_EchoRedactsMatchedPart(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, hidden, match, want string
	}{
		{name: "literal suffix", hidden: "s3", match: "cret", want: expect.Mask},
		{name: "line field", hidden: "field ", match: "fixture", want: expect.Mask},
		{name: "ordinary macro", hidden: "plain ", match: "fixture", want: "fixture"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, peer := pipe(t)
			if err := s.Redact("s3cret"); err != nil {
				t.Fatal(err)
			}
			if err := s.RedactPattern(regexp.MustCompile(`^field (\w+)$`)); err != nil {
				t.Fatal(err)
			}
			var out strings.Builder
			in := io.NopCloser(strings.NewReader(tt.hidden + tt.match))
			done := make(chan error, 1)
			go func() {
				done <- s.Interact(
					t.Context(),
					in,
					&out,
					expect.WithInteractEcho(true),
					expect.WithInteractInputCases(lit("macro", tt.match)),
				)
			}()
			peer.hear(tt.hidden)
			if err := <-done; err != nil || out.String() != tt.want {
				t.Fatalf("echo %q, want %q, err=%v", out.String(), tt.want, err)
			}
		})
	}
}

func TestInteract_EchoLineRulePastReturn(t *testing.T) {
	t.Parallel()
	const macro = "field fixture END"
	for _, tt := range []struct {
		name string
		in   io.Reader
		wait bool
		want string
	}{
		{name: "complete line", in: strings.NewReader(macro + " ok\n"), want: "field " + expect.Mask + " END"},
		{
			name: "unread suffix",
			in:   io.MultiReader(strings.NewReader(macro), strings.NewReader(" ok\n")),
			want: "field " + expect.Mask,
		},
		{name: "clean EOF", in: strings.NewReader(macro), wait: true, want: macro},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, _ := pipe(t)
			if err := s.RedactPattern(regexp.MustCompile(`^field (\w+) END ok$`)); err != nil {
				t.Fatal(err)
			}
			c := lit("macro", macro)
			if tt.wait {
				c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					return expect.Continue, nil
				}
			}
			var out strings.Builder
			err := s.Interact(
				t.Context(),
				io.NopCloser(tt.in),
				&out,
				expect.WithInteractEcho(true),
				expect.WithInteractInputCases(c),
			)
			if err != nil || out.String() != tt.want {
				t.Fatalf("echoed %q, want %q, err=%v", out.String(), tt.want, err)
			}
		})
	}
}

func TestInteract_RejectsLocalFullBuffer(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	input := strings.NewReader("unread")
	closeErr := errors.New("unexpected input close")
	err := s.Interact(t.Context(), failingInputClose{input, closeErr}, io.Discard, expect.WithInteractInputCases(expect.Case{Pattern: expect.FullBuffer()}))
	if _, ok := errors.AsType[*expect.ConfigError](err); !ok || errors.Is(err, closeErr) || input.Len() != len("unread") {
		t.Fatalf("input remaining %d, err %v", input.Len(), err)
	}
}
