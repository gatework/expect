package expect_test

import (
	"errors"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/gatework/expect"
)

func TestTap_FirstRead(t *testing.T) {
	t.Parallel()
	secrets := []string{"password"}
	patterns := []*regexp.Regexp{regexp.MustCompile(`key (\S+)`)}
	opt := expect.WithRedaction(secrets, patterns...)
	clear(secrets)
	clear(patterns)
	const input = "password key hidden\nready#"
	for range 2 {
		var dst memoryTap
		s, err := expect.NewSession(newChunkConn([]byte(input)), opt, expect.WithTap(&dst))
		if err != nil {
			t.Fatal(err)
		}
		r, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "ready#")})
		if err != nil || r.Before+r.Match != input {
			t.Fatalf("first match failed: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if dst.received.String() != expect.Mask+" key "+expect.Mask+"\nready#" {
			t.Fatal("first input reached tap without configured masks")
		}
	}
}

func TestTap_Validation(t *testing.T) {
	t.Parallel()
	var typedNil *memoryTap
	for _, opt := range []expect.SessionOption{
		expect.WithTap(nil), expect.WithTap(typedNil),
		expect.WithRedaction([]string{""}), expect.WithRedaction(nil, nil),
	} {
		c := newChunkConn(nil)
		s, err := expect.NewSession(c, opt)
		if s != nil || !errors.As(err, new(*expect.ConfigError)) {
			t.Fatalf("invalid option: %v, %v", s, err)
		}
		select {
		case <-c.closed:
			t.Fatal("invalid option closed the caller's transport")
		default:
		}
	}
}

type faultTap struct {
	fail  func() error
	calls int
}

func (d *faultTap) Received([]byte) error { d.calls++; return d.fail() }
func (d *faultTap) Sent([]byte) error     { d.calls++; return d.fail() }

func TestTap_Failure(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"read", "send", "flush"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			cause := errors.New("private destination")
			dst := &faultTap{fail: func() error { return cause }}
			opts := []expect.SessionOption{expect.WithTap(dst)}
			if phase == "flush" {
				opts = append(opts, expect.WithRedaction(nil, regexp.MustCompile("never")))
			}
			s, p := pipe(t, opts...)
			switch phase {
			case "read":
				p.say("input")
				<-s.Done()
			case "send":
				n, err := s.Send(t.Context(), "text")
				if n != 0 || !errors.Is(err, cause) || strings.Contains(err.Error(), cause.Error()) {
					t.Fatalf("failed before send: %d, %v", n, err)
				}
			case "flush":
				p.say("prompt")
				if _, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "prompt")}); err != nil {
					t.Fatal(err)
				}
			}
			if phase != "flush" && !errors.Is(s.Err(), cause) {
				t.Fatalf("failure did not retire session: %v", s.Err())
			}
			err := s.Close()
			if !errors.Is(err, cause) || strings.Contains(err.Error(), cause.Error()) || !errors.Is(s.Close(), err) || dst.calls != 1 {
				t.Fatalf("tap calls=%d, close=%v", dst.calls, err)
			}
		})
	}
}

func TestTap_AbortedCallback(t *testing.T) {
	t.Parallel()
	for _, kind := range []expect.CallbackFailure{expect.CallbackExited, expect.CallbackPanicked} {
		for _, phase := range []string{"read", "flush"} {
			t.Run(string(kind)+"/"+phase, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					dst := &faultTap{fail: func() error {
						if kind == expect.CallbackExited {
							runtime.Goexit()
						}
						panic("private panic")
					}}
					opts := []expect.SessionOption{expect.WithTap(dst)}
					if phase == "flush" {
						opts = append(opts, expect.WithRedaction(nil, regexp.MustCompile("never")))
					}
					s, p := pipe(t, opts...)
					p.say("prompt")
					synctest.Wait()
					if phase == "read" && s.Err() == nil {
						t.Error("aborted read left session live")
					}
					err := s.Close()
					failure, ok := errors.AsType[*expect.CallbackError](err)
					if !ok || failure.Kind != kind || strings.Contains(err.Error(), "private") || dst.calls != 1 {
						t.Fatalf("tap calls=%d, close=%v", dst.calls, err)
					}
				})
			})
		}
	}
}
