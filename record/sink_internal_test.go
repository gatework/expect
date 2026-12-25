package record

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestTranscript_ResizeAfterTruncation(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	c, err := newCastSink(&buf, Meta{}, time.Now(), 512)
	if err != nil {
		t.Fatal(err)
	}
	tr := &Transcript{cast: c, now: time.Now}
	if err := tr.Received(bytes.Repeat([]byte{'x'}, 512)); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := tr.Resize(80, 24); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	cast, err := ReadCast(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(cast.Frames) != 1 || cast.Frames[0].Kind != FrameMarker ||
		!strings.Contains(cast.Frames[0].Data, "truncated") {
		t.Fatalf("want only a truncation marker, got %+v", cast.Frames)
	}
}

// TestAppendJSONString checks that the hand-written encoder decodes to
// exactly what json.Marshal of the same string decodes to.
func TestAppendJSONString(t *testing.T) {
	t.Parallel()
	inputs := [][]byte{
		[]byte(`plain "quoted" \ back`), []byte("ctl \x00\x01\x1f\x7f\b\f"), []byte("crlf\r\n\ttab"),
		[]byte("utf8 你好    "), []byte("bad \xff\xfe \xe4\xbd"), {},
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		b := make([]byte, rng.IntN(16))
		for i := range b {
			b[i] = byte(rng.Uint32())
		}
		inputs = append(inputs, b)
	}
	for _, in := range inputs {
		got := appendJSONString(nil, in)
		want, err := json.Marshal(string(in))
		if err != nil {
			t.Fatal(err)
		}
		var g, w string
		if err := json.Unmarshal(got, &g); err != nil {
			t.Fatalf("%q encoded to invalid JSON %s: %v", in, got, err)
		}
		if err := json.Unmarshal(want, &w); err != nil {
			t.Fatal(err)
		}
		if g != w {
			t.Fatalf("%q: decoded %q, json.Marshal decodes %q", in, g, w)
		}
	}
}

// TestBufferedFile_FlushesLater checks that buffered bytes reach the file
// after flushDelay without further writes, and at Close.
func TestBufferedFile_FlushesLater(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(dir, "a.log")
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		b := newBufferedFile(f, false)
		if _, err := b.Write([]byte("one\n")); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(path); len(got) != 0 {
			t.Fatalf("flushed early: %q", got)
		}
		time.Sleep(flushDelay)
		synctest.Wait()
		if got, _ := os.ReadFile(path); string(got) != "one\n" {
			t.Fatalf("after delay: %q", got)
		}
		if _, err := b.Write([]byte("two\n")); err != nil {
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(path); string(got) != "one\ntwo\n" {
			t.Fatalf("after close: %q", got)
		}
		if _, err := b.Write([]byte("x")); err == nil {
			t.Fatal("write after close succeeded")
		}
	})
}

// TestBufferedFile_Through checks that a Required transcript writes at once.
func TestBufferedFile_Through(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "a.log")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	b := newBufferedFile(f, true)
	defer b.Close()
	if _, err := b.Write([]byte("now\n")); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(path); string(got) != "now\n" {
		t.Fatalf("not written through: %q", got)
	}
}

func TestTranscript_RequiredFailurePersists(t *testing.T) {
	t.Parallel()
	r, err := New(Config{Enabled: true, Required: true, Dir: t.TempDir(), Formats: []Format{FormatLog}})
	if err != nil {
		t.Fatal(err)
	}
	tr, err := r.Open(Meta{Session: "sticky"})
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.closers[0].Close(); err != nil {
		t.Fatal(err)
	}
	first := tr.Received([]byte("input"))
	if first == nil {
		t.Fatal("required recorder accepted failed write")
	}
	for _, err := range []error{tr.Sent(nil), tr.Sent([]byte("next")), tr.Close()} {
		if !errors.Is(err, first) {
			t.Fatalf("lost first failure: %v", err)
		}
	}
}

func TestTranscript_StandaloneCR(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		send bool
		want string
	}{
		{name: "close", want: " << device\r"},
		{name: "switch direction", send: true, want: " << device\r\n >> cmd\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			at := time.Now()
			tr := &Transcript{text: &textSink{w: &buf}, now: func() time.Time { return at }}
			if err := tr.Received([]byte("device\r")); err != nil {
				t.Fatal(err)
			}
			if tt.send {
				if err := tr.Sent([]byte("cmd\r")); err != nil {
					t.Fatal(err)
				}
				if err := tr.Sent([]byte("\n")); err != nil {
					t.Fatal(err)
				}
			}
			if err := tr.Close(); err != nil {
				t.Fatal(err)
			}
			text := strings.ReplaceAll(buf.String(), at.Format(stampLayout), "")
			if text != tt.want {
				t.Fatalf("log = %q", text)
			}
		})
	}
}
