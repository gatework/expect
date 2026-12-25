package spawn

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/gatework/expect"
)

func TestEnvironmentBlock(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		env  []string
		want []uint16
	}{
		{nil, nil}, {[]string{}, []uint16{0, 0}}, {[]string{"A=1", "B=中"}, []uint16{'A', '=', '1', 0, 'B', '=', '中', 0, 0}},
	} {
		p, err := environmentBlock(tt.env)
		if err != nil {
			t.Fatal(err)
		}
		if (p == nil) != (tt.env == nil) || !slices.Equal(p, tt.want) {
			t.Fatalf("environment block for %q", tt.env)
		}
	}
	if _, err := environmentBlock([]string{"A=x\x00y"}); err == nil {
		t.Fatal("accepted embedded NUL")
	}
}

func TestStart_ExplicitEnvironment(t *testing.T) {
	t.Parallel()
	root := os.Getenv("SystemRoot")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p, err := Start(ctx, filepath.Join(root, "System32", "cmd.exe"), []string{"/d", "/c", "echo %EXPECT_LEFT%%EXPECT_RIGHT%"}, WithEnv([]string{"EXPECT_LEFT=left", "EXPECT_RIGHT=right", "SystemRoot=" + root}), WithSessionOptions(expect.WithoutRecording()))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.Session().Expect(ctx, []expect.Case{{Pattern: expect.Literal("leftright")}}); err != nil {
		t.Fatal(err)
	}
}

func TestStart_RejectsOversizedWindow(t *testing.T) {
	t.Parallel()
	p, err := Start(t.Context(), "unused", nil, WithSize(0x8000, 80), WithSessionOptions(expect.WithoutRecording()))
	if p != nil {
		_ = p.Close()
	}
	if _, ok := errors.AsType[*expect.ConfigError](err); !ok {
		t.Fatalf("Start=%v", err)
	}
}
