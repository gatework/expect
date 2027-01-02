package expect_test

import (
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"

	"github.com/gatework/expect"
)

type finalInput struct {
	data string
	err  error
}

func (in finalInput) Read(p []byte) (int, error) {
	return copy(p, in.data), in.err
}

func TestInteract_FinalInput(t *testing.T) {
	t.Parallel()
	readErr := privateIOError("private read failure")
	handlerErr := errors.New("handler failed")
	for _, tc := range []struct {
		name, data    string
		read, handler error
	}{
		{"escape", "\x1d", readErr, nil},
		{"macro", "!", readErr, nil},
		{"macro and handler failure", "!", readErr, handlerErr},
		{"joined EOF and failure", "!", errors.Join(io.EOF, readErr), nil},
		{"clean EOF", "!", io.EOF, nil},
		{"wrapped EOF", "\x1d", errors.Join(io.EOF), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, _ := pipe(t)
			calls := 0
			c := lit("macro", "!")
			c.Handler = func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
				if r.Source != expect.SourceLocal || r.Match != "!" {
					t.Fatal("unexpected macro result")
				}
				calls++
				return expect.Return, tc.handler
			}
			in := io.NopCloser(finalInput{tc.data, tc.read})
			err := s.Interact(t.Context(), in, io.Discard, expect.WithInteractInputCases(c))
			if calls != strings.Count(tc.data, "!") || s.Stats().Sent != 0 {
				t.Fatalf("handled %d macros, sent %d bytes", calls, s.Stats().Sent)
			}
			if !errors.Is(tc.read, readErr) {
				if err != nil {
					t.Fatalf("clean end: %v", err)
				}
				return
			}
			if !errors.Is(err, readErr) || errors.Is(err, handlerErr) != (tc.handler != nil) ||
				strings.Contains(err.Error(), readErr.Error()) {
				t.Fatalf("input failure lost or exposed: %v", err)
			}
		})
	}
}

type abnormalInputClose struct {
	io.Reader
	kind expect.CallbackFailure
}

func (in abnormalInputClose) Close() error {
	if in.kind == expect.CallbackPanicked {
		panic("private close details")
	}
	runtime.Goexit()
	return nil
}

func TestInteract_AbnormalInputClose(t *testing.T) {
	t.Parallel()
	for _, kind := range []expect.CallbackFailure{expect.CallbackExited, expect.CallbackPanicked} {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, peer := pipe(t)
				readErr := privateIOError("private read failure")
				in := abnormalInputClose{iotest.ErrReader(readErr), kind}
				result := make(chan error, 1)
				go func() {
					defer close(result)
					defer func() {
						if recover() != nil {
							result <- errors.New("panic escaped")
						}
					}()
					result <- s.Interact(t.Context(), in, io.Discard)
				}()
				err := <-result
				fault, ok := errors.AsType[*expect.CallbackError](err)
				if !ok || fault.Kind != kind || !errors.Is(err, readErr) || strings.Contains(err.Error(), "private") {
					t.Fatalf("input close failure lost or exposed: %v", err)
				}
				peer.say("ok")
				synctest.Wait()
				if _, err := s.Poll(t.Context(), []expect.Case{lit("still live", "ok")}); err != nil {
					t.Fatalf("input close failure retired the session: %v", err)
				}
			})
		})
	}
}
