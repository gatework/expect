package expect_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gatework/expect"
)

// A value error exposes its underlying string to %#v even when nested.
type privateIOError string

func (e privateIOError) Error() string             { return string(e) }
func (e privateIOError) Write([]byte) (int, error) { return 0, e }

// TestErrors_NoPayload checks ERR-5: errors and formatted values carry
// metadata only, never device output, patterns or causes' text.
func TestErrors_NoPayload(t *testing.T) {
	t.Parallel()
	const secret = "s3cret-payload"
	cause := privateIOError(secret)
	_, compileErr := expect.Compile(`(` + secret)
	values := []any{
		&expect.WriteError{Written: 3, Cause: cause},
		&expect.RouteError{Route: 1, Target: 2, Written: 3, Cause: cause},
		&expect.CaseLimitError{Name: "confirm", CaseIndex: 0, RuleIndex: -1},
		&expect.CallbackError{Kind: expect.CallbackPanicked},
		&expect.ConfigError{Option: "secret", Reason: "empty", Cause: cause},
		compileErr, expect.Literal("\xff" + secret).Fold().ValidateText(),
		expect.Literal(secret), expect.Glob(secret), expect.Line(secret),
		expect.All(expect.Literal(secret), expect.Literal("x")), expect.MustCompile(secret),
		expect.Case{Name: "confirm", Pattern: expect.Literal(secret)},
		expect.Result{Before: secret, Match: secret, Output: secret},
		expect.Capture{Name: "host", Text: secret},
	}
	for _, v := range values {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
			if got := fmt.Sprintf(verb, v); strings.Contains(got, secret) {
				t.Errorf("%T %s reveals payload: %s", v, verb, got)
			}
		}
	}
	for _, err := range []error{&expect.WriteError{Cause: cause}, &expect.RouteError{Cause: cause}, &expect.ConfigError{Cause: cause}} {
		if !errors.Is(err, cause) {
			t.Errorf("%T does not unwrap its cause", err)
		}
	}
	if !errors.Is(compileErr, expect.ErrInvalidPattern) {
		t.Errorf("compile error %v is not ErrInvalidPattern", compileErr)
	}
}

// Application transports can include peer data in any of their errors.
type privateTransport struct{ cause privateIOError }

func (t privateTransport) Write([]byte) (int, error) { return 0, t.cause }

func (t privateTransport) Read([]byte) (int, error)                   { return 0, t.cause }
func (t privateTransport) Close() error                               { return t.cause }
func (t privateTransport) SetSize(int, int) error                     { return t.cause }
func (t privateTransport) Break(context.Context, time.Duration) error { return t.cause }
func (t privateTransport) SetWriteDeadline(time.Time) error           { return t.cause }

func TestErrors_PrivateTransport(t *testing.T) {
	t.Parallel()
	cause := privateIOError("private transport details")
	s, err := expect.NewSession(privateTransport{cause: cause}, expect.WithoutRecording())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	<-s.Done()
	_, readErr := s.Poll(t.Context(), nil)
	_, writeErr := s.Send(t.Context(), "command")
	for op, failure := range map[string]error{
		"read":     readErr,
		"session":  s.Err(),
		"deadline": writeErr,
		"break":    s.SendBreak(t.Context(), time.Second),
		"resize":   s.Resize(20, 80),
		"close":    s.Close(),
	} {
		if !errors.Is(failure, cause) || strings.Contains(fmt.Sprintf("%v %+v %#v", failure, failure, failure), cause.Error()) {
			t.Errorf("%s: missing or exposed cause: %v", op, failure)
		}
	}
}
