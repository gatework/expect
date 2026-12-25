package expecttest

import (
	"io"
	"net"
	"strings"
	"testing"
)

func TestPeer_HearMasked(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, pattern, input string
	}{
		{name: "repeated field", pattern: "key=******key=", input: "key=fixturekey="},
		{name: "overlapping delimiter", pattern: "******abab!", input: "abababab!"},
		{name: "several masks", pattern: "******:******:", input: "first:second:"},
		{name: "last field", pattern: "key=******", input: "key=fixture\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			local, remote := net.Pipe()
			defer local.Close()
			go func() {
				defer remote.Close()
				_, _ = io.WriteString(remote, tt.input+"!")
			}()
			p := &Peer{conn: local}
			if err := p.step(HearMasked(tt.pattern)); err != nil {
				t.Fatal(err)
			}
			if err := p.step(Hear("!")); err != nil {
				t.Fatalf("next step lost its position: %v", err)
			}
		})
	}
}

func TestPeer_ErrorsOmitPayload(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		steps []Step
	}{
		{name: "literal", steps: []Step{Hear("expected")}},
		{name: "masked", steps: []Step{HearMasked("******\n")}},
		{name: "extra"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			local, remote := net.Pipe()
			defer local.Close()
			go func() {
				defer remote.Close()
				_, _ = io.WriteString(remote, "sensitive")
			}()
			p := &Peer{conn: local, steps: tt.steps}
			p.play()
			err := p.Err()
			if err == nil || strings.Contains(err.Error(), "sensitiv") || strings.Contains(err.Error(), "expected") {
				t.Fatalf("unexpected error or payload in diagnostic: %v", err)
			}
		})
	}
}

func TestLogWriter_SplitUTF8(t *testing.T) {
	t.Parallel()
	w := &logWriter{tb: t}
	const line = "你好"
	for _, b := range []byte(line) {
		if n, err := w.Write([]byte{b}); err != nil || n != 1 {
			t.Fatalf("write = %d, %v", n, err)
		}
	}
	if got := w.line.String(); got != line {
		t.Fatalf("partial line = %q, want %q", got, line)
	}
}
