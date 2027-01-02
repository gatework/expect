package expect_test

import (
	"context"
	"errors"
	"io"
	"regexp"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/gatework/expect"
)

type boundedOutput struct{ strings.Builder }

func (w *boundedOutput) Write(p []byte) (int, error) {
	if cap(p) != len(p) {
		return 0, errors.New("output contains spare capacity")
	}
	return w.Builder.Write(p)
}

func TestForwardingReceivers_OutputBoundary(t *testing.T) {
	t.Parallel()
	const body = "public|pending"
	for _, tc := range []struct {
		name, want string
	}{
		{"Interact", body},
		{"Relay", "public"},
		{"RelayForwardMatches", "public|"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, peer := pipe(t)
				peer.say(body)
				synctest.Wait()
				var out boundedOutput
				cases := []expect.Case{lit("delimiter", "|")}
				var err error
				if tc.name == "Relay" {
					err = expect.Relay(t.Context(), []expect.Route{{Source: s, Output: &out, Cases: cases}})
				} else {
					err = forwardPending(t.Context(), s, &out, cases, tc.name == "RelayForwardMatches")
				}
				if err != nil || out.String() != tc.want {
					t.Fatalf("forwarded %d bytes, err %v", out.Len(), err)
				}
				if r, err := s.Poll(t.Context(), []expect.Case{lit("tail", "pending")}); err != nil || r.Before != "" {
					t.Fatalf("remaining input = %q, %v", r.Before, err)
				}
			})
		})
	}
}

func TestForwardingReceivers_OutputLimit(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Relay", "Interact"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, peer := pipe(t)
				if err := s.Redact("s3cret"); err != nil {
					t.Fatal(err)
				}
				peer.say("s3cret?a!b#tail")
				synctest.Wait()
				cases := []expect.Case{
					{Pattern: expect.Literal("?"), NoConsume: true},
					{Pattern: expect.Literal("?"), Omit: true},
					{Pattern: expect.MustCompile("(!)")},
					{Pattern: expect.Literal("#")},
				}
				var hits []expect.Result
				for i := range cases {
					cases[i].Handler = func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
						hits = append(hits, r)
						if r.Match == "#" {
							return expect.Return, nil
						}
						return expect.Continue, nil
					}
				}
				// The preview consumes nothing, '?' is omitted, and "a!"
				// fills the remaining two bytes. The crossing "b#" is consumed.
				var out strings.Builder
				err := forwardPending(t.Context(), s, &out, cases, name == "Relay", expect.WithOutputLimit(8))
				if !errors.Is(err, expect.ErrOutputLimit) || len(hits) != 3 {
					t.Fatalf("handlers = %d, err = %v", len(hits), err)
				}
				if hits[0].Before != "s3cret" || hits[1].Match != "?" || hits[2].Before != "a" ||
					len(hits[2].Captures) != 1 || hits[2].Captures[0].Text != "!" || hits[2].Output != "" {
					t.Fatal("handler result lost raw input or acquired cumulative output")
				}
				if !strings.HasPrefix(out.String(), "******?a!b#") {
					t.Fatalf("forwarded output = %q", out.String())
				}
				if r, err := s.Poll(t.Context(), []expect.Case{lit("tail", "tail")}); err != nil || r.Before != "" {
					t.Fatalf("remaining input = %q, %v", r.Before, err)
				}
			})
		})
	}
}

// BenchmarkForwarding measures a stream of continued matches with output
// collection requested. Neither receiver returns a cumulative Result.
func BenchmarkForwarding(b *testing.B) {
	body := []byte(strings.Repeat(strings.Repeat("x", 255)+"!", 512))
	cases := []expect.Case{{
		Pattern: expect.Literal("!"),
		Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			return expect.Continue, nil
		},
	}}
	for _, name := range []string{"Relay", "Interact"} {
		b.Run(name, func(b *testing.B) {
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for b.Loop() {
				conn := newChunkConn(body)
				conn.eof = true
				s, err := expect.NewSession(conn)
				if err != nil {
					b.Fatal(err)
				}
				<-s.Done()
				err = forwardPending(b.Context(), s, io.Discard, cases, name == "Relay", expect.WithOutput())
				if closeErr := s.Close(); err != nil || closeErr != nil {
					b.Fatal(err, closeErr)
				}
			}
		})
	}
}

func TestForwardingReceivers_PrivateOutputFailure(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"relay", "interact"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, p := pipe(t)
			p.say("ready!")
			cause := privateIOError("private destination details")
			err := forwardPending(t.Context(), s, cause, []expect.Case{lit("end", "!")}, name == "relay")
			if !errors.Is(err, cause) || strings.Contains(err.Error(), cause.Error()) {
				t.Fatalf("missing or exposed cause: %v", err)
			}
		})
	}
}

func TestForwardingReceivers_IncompleteLine(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"relay", "interact"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, p := pipe(t)
			if err := s.RedactPattern(regexp.MustCompile(`^field (\w+) END ok$`)); err != nil {
				t.Fatal(err)
			}
			p.say("public\nfield fixture END")
			var out strings.Builder
			err := forwardPending(t.Context(), s, &out, []expect.Case{lit("end", " END")}, name == "relay")
			if err != nil || !strings.HasPrefix(out.String(), "public\n") || strings.Contains(out.String(), "fixture") || !strings.Contains(out.String(), expect.Mask) {
				t.Fatalf("incomplete line %q, err=%v", out.String(), err)
			}
			p.say(" ok\nnext!")
			out.Reset()
			err = forwardPending(t.Context(), s, &out, []expect.Case{lit("end", "!")}, name == "relay")
			if err != nil || !strings.HasPrefix(out.String(), expect.Mask+"\n") {
				t.Fatalf("continuation %q, err=%v", out.String(), err)
			}
		})
	}
}

type failingOutput struct {
	calls  int
	failAt int
	cause  error
}

func (w *failingOutput) Write(p []byte) (int, error) {
	w.calls++
	if w.calls >= w.failAt {
		return 0, w.cause
	}
	return len(p), nil
}

func TestForwardingReceivers_FlushOnFailure(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"relay", "interact"} {
		for _, failAt := range []int{0, 1, 2} {
			t.Run(name+"/"+[]string{"handler", "output", "both"}[failAt], func(t *testing.T) {
				t.Parallel()
				s, p := pipe(t)
				if err := s.RedactPattern(regexp.MustCompile(`^field (\w+) END ok$`)); err != nil {
					t.Fatal(err)
				}
				p.say("complete\nfield fixture END")
				var output strings.Builder
				var dst io.Writer = &output
				w := &failingOutput{failAt: failAt, cause: privateIOError("private output details")}
				if failAt != 0 {
					dst = w
				}
				cause := errors.New("handler failed")
				stop := lit("end", " END")
				stop.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					return expect.Return, cause
				}
				err := forwardPending(t.Context(), s, dst, []expect.Case{stop}, name == "relay")
				if errors.Is(err, cause) != (failAt != 1) || errors.Is(err, w.cause) != (failAt != 0) || w.calls != failAt {
					t.Fatalf("output calls %d, err %v", w.calls, err)
				}
				if failAt == 0 && output.String() != "complete\nfield "+expect.Mask {
					t.Fatalf("redacted tail %q", output.String())
				}
			})
		}
	}
}

func TestForwardingReceivers_PendingLimit(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Relay", "Interact"} {
		for _, tc := range []struct {
			name    string
			pattern expect.Pattern
			wantErr error
		}{
			{"full", expect.FullBuffer(), expect.ErrBufferLimit},
			{"end", expect.EOF(), expect.ErrBufferLimit},
			{"miss", expect.Literal("missing"), expect.ErrBufferLimit},
			{"prefix", expect.Literal("#"), nil},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					s, p := pipe(t)
					if _, err := io.WriteString(p.conn, "abc#tail"); err != nil {
						t.Fatal(err)
					}
					_ = p.conn.Close()
					synctest.Wait()
					err := forwardPending(t.Context(), s, io.Discard, []expect.Case{{Pattern: tc.pattern}}, name == "Relay", expect.WithPendingLimit(4))
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("forward: %v, want %v", err, tc.wantErr)
					}
					want := "abc#tail"
					if tc.wantErr == nil {
						want = "tail"
					}
					if r, err := s.Poll(t.Context(), []expect.Case{lit("remaining", want)}); err != nil || r.Before != "" {
						t.Fatalf("remaining input: %+v, %v", r, err)
					}
				})
			})
		}
	}
}
