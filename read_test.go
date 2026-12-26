package expect_test

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/gatework/expect"
)

type inputStream struct {
	io.ReadCloser
	io.Writer
}

func TestSession_TruncatedLine(t *testing.T) {
	t.Parallel()
	const body = "public\nfield fixture END"
	for _, tt := range []struct {
		name string
		end  error
	}{
		{"clean", io.EOF},
		{"truncated", io.ErrUnexpectedEOF},
		{"joined", errors.Join(io.EOF, expect.ErrClosed, io.ErrUnexpectedEOF)},
	} {
		for _, receiver := range []string{"interact", "relay"} {
			t.Run(tt.name+"/"+receiver, func(t *testing.T) {
				t.Parallel()
				var tap memoryTap
				var logs logSink
				pr, pw := io.Pipe()
				defer pw.Close()
				s, err := expect.NewSession(inputStream{pr, io.Discard}, expect.WithTap(&tap), expect.WithLogger(slog.New(&logs)), expect.WithMatchTrace(64))
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				if err := s.RedactPattern(regexp.MustCompile(`^field (\w+) END ok$`)); err != nil {
					t.Fatal(err)
				}
				if _, err := io.WriteString(pw, body); err != nil {
					t.Fatal(err)
				}
				_ = pw.CloseWithError(tt.end)
				<-s.Done()
				r, err := s.Poll(t.Context(), nil)
				if !errors.Is(err, tt.end) || r.Before != body {
					t.Fatalf("raw input %q, err %v", r.Before, err)
				}
				_, attrs, ok := logs.find("expect: scan")
				if !ok {
					t.Fatal("missing scan trace")
				}
				var out bytes.Buffer
				if err := forwardPending(t.Context(), s, &out, []expect.Case{lit("stop", " END")}, receiver == "relay"); err != nil {
					t.Fatal(err)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				for kind, text := range map[string]string{"trace": attrs["tail"].String(), "output": out.String(), "tap": tap.received.String()} {
					if !strings.Contains(text, "public") || strings.Contains(text, "fixture") == errors.Is(tt.end, io.ErrUnexpectedEOF) {
						t.Errorf("unexpected %s %q", kind, text)
					}
				}
			})
		}
	}
}

// faultyReader supplies empty or impossible reads before a normal EOF.
type faultyReader struct {
	count int
	left  int
	err   error
}

func (r *faultyReader) Read([]byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	r.left--
	return r.count, r.err
}

func TestSession_ReadProgress(t *testing.T) {
	t.Parallel()
	bad := privateIOError("private read failure")
	for _, tt := range []struct {
		name   string
		reader faultyReader
		want   error
	}{
		{"transient", faultyReader{left: 2}, io.EOF},
		{"stalled", faultyReader{left: 101}, io.ErrNoProgress},
		{"negative", faultyReader{count: -1, left: 1, err: bad}, bad},
		{"oversized", faultyReader{count: 1 << 20, left: 1, err: bad}, bad},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, err := expect.NewSession(inputStream{io.NopCloser(&tt.reader), io.Discard})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			<-s.Done()
			if err := s.Err(); !errors.Is(err, tt.want) || strings.Contains(err.Error(), bad.Error()) {
				t.Fatalf("read returned %v, want %v with private cause", err, tt.want)
			}
		})
	}
}

func TestInteract_StalledInput(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	in := io.NopCloser(&faultyReader{left: 101})
	if err := s.Interact(t.Context(), in, io.Discard); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("stalled input: %v", err)
	}
}
