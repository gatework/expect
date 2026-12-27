package expect_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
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
	s, err := expect.NewSession(privateTransport{cause: cause})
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

func TestNestedPayloadBoundaries(t *testing.T) {
	t.Parallel()
	const marker = "private-payload"
	cause := privateIOError(marker)
	capture := expect.Capture{Text: marker, Matched: true}
	result := expect.Result{Before: marker, Match: marker, Output: marker, Captures: []expect.Capture{capture}}
	var logs bytes.Buffer
	for _, v := range []any{
		result, capture,
		&expect.WriteError{Cause: cause}, &expect.RouteError{Cause: cause}, &expect.ConfigError{Cause: cause},
		expect.WriteError{Cause: cause}, expect.RouteError{Cause: cause}, expect.ConfigError{Cause: cause},
	} {
		nested := struct{ Items []any }{[]any{v}}
		encoded, err := json.Marshal(nested)
		if err != nil || bytes.Contains(encoded, []byte(marker)) {
			t.Fatalf("nested JSON leaked %T or failed: %v", v, err)
		}
		for _, h := range []slog.Handler{slog.NewJSONHandler(&logs, nil), slog.NewTextHandler(&logs, nil)} {
			logs.Reset()
			slog.New(h).LogAttrs(t.Context(), slog.LevelInfo, "wait", slog.Any("direct", v), slog.Any("nested", nested))
			if strings.Contains(logs.String(), marker) {
				t.Fatalf("slog exposed %T", v)
			}
		}
		typ := reflect.Indirect(reflect.ValueOf(v)).Type()
		for _, field := range reflect.VisibleFields(typ) {
			switch field.Name {
			case "Before", "Match", "Output", "Captures", "Text", "Cause":
				if field.Tag.Get("json") != "-" || field.Tag.Get("yaml") != "-" {
					t.Fatalf("unsafe encoding tag on %s.%s", typ, field.Name)
				}
			}
		}
	}
	if result.Captures[0].Text != marker || result.Buffer() != marker+marker {
		t.Fatal("in-process data was redacted")
	}
}
