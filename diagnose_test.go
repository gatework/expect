package expect_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

// logSink keeps log records for assertions.
type logSink struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (h *logSink) Enabled(context.Context, slog.Level) bool { return true }
func (h *logSink) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recs = append(h.recs, r.Clone())
	return nil
}
func (h *logSink) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *logSink) WithGroup(string) slog.Handler      { return h }

// find returns the first record with msg and its attributes.
func (h *logSink) find(msg string) (slog.Level, map[string]slog.Value, bool) {
	return h.findWith(msg, "")
}

// findWith returns the first record with msg that has attribute key
// (any record with msg when key is empty).
func (h *logSink) findWith(msg, key string) (slog.Level, map[string]slog.Value, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.recs {
		if r.Message != msg {
			continue
		}
		attrs := map[string]slog.Value{}
		r.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value; return true })
		if _, ok := attrs[key]; key == "" || ok {
			return r.Level, attrs, true
		}
	}
	return 0, nil, false
}

// TestWaitFailed_Diagnostics checks the Info line of a timed-out wait:
// metadata by default, a redacted tail with WithMatchTrace.
func TestWaitFailed_Diagnostics(t *testing.T) {
	t.Parallel()
	for _, trace := range []int{0, 12} {
		synctest.Test(t, func(t *testing.T) {
			var logs logSink
			local, remote := net.Pipe()
			s, err := expect.NewSession(local, expect.WithoutRecording(), expect.WithLogger(slog.New(&logs)), expect.WithMatchTrace(trace))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close(); _ = remote.Close() }()
			if err := s.Redact("s3cret-key"); err != nil {
				t.Fatal(err)
			}
			// The 12-byte tail starts inside the secret.
			_, _ = io.WriteString(remote, "user admin key s3cret-key\r\n% Invalid input")
			synctest.Wait()
			_, err = s.Expect(t.Context(), []expect.Case{lit("prompt", "r1#"), {Pattern: expect.Glob("*[Y/N]")}}, expect.WithTimeout(time.Second))
			if !errors.Is(err, expect.ErrTimeout) {
				t.Fatalf("got %v", err)
			}
			level, attrs, ok := logs.find("expect: wait failed")
			if !ok || level != slog.LevelInfo {
				t.Fatalf("no failed-wait line: %v %v", ok, level)
			}
			if got := attrs["cases"].Any().([]string); !slices.Equal(got, []string{"prompt", "case#1:glob"}) {
				t.Errorf("cases %v", got)
			}
			if attrs["pending"].Int64() != 42 || attrs["timeout"].Duration() != time.Second || attrs["idle_for"].Duration() != time.Second {
				t.Errorf("attrs %v", attrs)
			}
			tail, has := attrs["tail"]
			switch {
			case trace == 0 && has:
				t.Errorf("tail logged without WithMatchTrace: %v", tail)
			case trace > 0 && tail.String() != `"Invalid input"` && tail.String() != `"nvalid input"`:
				t.Errorf("tail %v", tail)
			}
			logs.mu.Lock()
			defer logs.mu.Unlock()
			for _, r := range logs.recs {
				r.Attrs(func(a slog.Attr) bool {
					if v := a.Value.String(); strings.Contains(v, "cret") || strings.Contains(v, "s3c") {
						t.Errorf("%s %s leaks the secret: %s", r.Message, a.Key, v)
					}
					return true
				})
			}
		})
	}
}

// TestMatchTrace_Scan checks the per-scan Debug line and that the tail is
// masked when a secret straddles its start.
func TestMatchTrace_Scan(t *testing.T) {
	t.Parallel()
	var logs logSink
	local, remote := net.Pipe()
	t.Cleanup(func() { _ = remote.Close() })
	s, err := expect.NewSession(local, expect.WithoutRecording(), expect.WithLogger(slog.New(&logs)), expect.WithMatchTrace(20))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Redact("topsecretvalue"); err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.WriteString(remote, strings.Repeat("x", 300)+"topsecretvalue r1#") }()
	if _, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "r1#")}); err != nil {
		t.Fatal(err)
	}
	level, attrs, ok := logs.findWith("expect: scan", "hit")
	if !ok || level != slog.LevelDebug || attrs["hit"].String() != "prompt" {
		t.Fatalf("scan line: %v %v %v", ok, level, attrs)
	}
	if tail := attrs["tail"].String(); strings.Contains(tail, "value") || strings.Contains(tail, "secret") || !strings.Contains(tail, "r1#") {
		t.Fatalf("tail %s", tail)
	}
}

func TestMatchTrace_LineRuleKeepsContext(t *testing.T) {
	t.Parallel()
	for _, consumed := range []bool{false, true} {
		name := "long line"
		if consumed {
			name = "partially consumed line"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var logs logSink
			s, p := pipe(t, expect.WithLogger(slog.New(&logs)), expect.WithMatchTrace(32))
			if err := s.RedactPattern(regexp.MustCompile(`^field (\w+)$`)); err != nil {
				t.Fatal(err)
			}
			size := 400
			if consumed {
				size = 80
			}
			p.say("field " + strings.Repeat("s", size) + "\nready\n")
			cases := []expect.Case{lit("ready", "ready\n")}
			if consumed {
				header := lit("header", "field ")
				header.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					return expect.Continue, nil
				}
				cases = append([]expect.Case{header}, cases...)
			}
			if _, err := s.Expect(t.Context(), cases); err != nil {
				t.Fatal(err)
			}
			logs.mu.Lock()
			defer logs.mu.Unlock()
			seen := false
			for _, r := range logs.recs {
				r.Attrs(func(a slog.Attr) bool {
					if a.Key == "tail" {
						if got := a.Value.String(); strings.Contains(got, "ssss") {
							t.Error("trace contains redacted line data")
						} else if strings.Contains(got, expect.Mask) && strings.Contains(got, "ready") {
							seen = true
						}
					}
					return true
				})
			}
			if !seen {
				t.Fatal("trace omitted the redacted line and following text")
			}
		})
	}
}
