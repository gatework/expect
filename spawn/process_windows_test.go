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
	p, err := Start(ctx, filepath.Join(root, "System32", "cmd.exe"), []string{"/d", "/c", "echo %EXPECT_LEFT%%EXPECT_RIGHT%"},
		WithEnv([]string{"EXPECT_LEFT=left", "EXPECT_RIGHT=right", "SystemRoot=" + root}))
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
	p, err := Start(t.Context(), "unused", nil, WithSize(0x8000, 80))
	if p != nil {
		_ = p.Close()
	}
	if _, ok := errors.AsType[*expect.ConfigError](err); !ok {
		t.Fatalf("Start=%v", err)
	}
}

func TestStart_CanceledDuringSetup(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	opt := expect.WithObserver(func(ev expect.Event) {
		if ev.Op == expect.OpOpen {
			cancel()
		}
	})
	cmd := filepath.Join(os.Getenv("SystemRoot"), "System32", "cmd.exe")
	p, err := Start(ctx, cmd, []string{"/d", "/c", "exit 0"}, WithSessionOptions(opt))
	if p != nil {
		_ = p.Close()
	}
	if p != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("started=%t, err=%v", p != nil, err)
	}
}

// A command that stays alive with the console open exercises termination,
// pending reads and the lifetime of a borrowed Terminal handle.
func TestConPTY_CloseAndResize(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := filepath.Join(os.Getenv("SystemRoot"), "System32", "cmd.exe")
	p, err := Start(ctx, cmd, []string{"/d", "/q", "/k", "echo ready"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.Session().Expect(ctx, []expect.Case{{Pattern: expect.Literal("ready")}}); err != nil {
		t.Fatal(err)
	}
	term := p.Terminal()
	if err := term.SetSize(30, 100); err != nil {
		t.Fatal(err)
	}
	// cmd removes the caret. Matching the reply cannot succeed on an
	// echo of the command itself.
	if _, err := p.Session().Send(ctx, "echo round^trip\r"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Session().Expect(ctx, []expect.Case{{Pattern: expect.Literal("roundtrip")}}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- p.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Close did not stop the console")
	}
	if err := term.SetSize(24, 80); !errors.Is(err, expect.ErrClosed) {
		t.Fatalf("resize after close: %v", err)
	}
	first, err := p.Wait()
	if next, again := p.Wait(); first != next || !errors.Is(again, err) {
		t.Fatalf("Wait changed from %v/%v to %v/%v", first, err, next, again)
	}
}
