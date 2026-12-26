//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package spawn_test

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/gatework/expect"
	"github.com/gatework/expect/spawn"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestStart_ValidatesSessionBeforeExec(t *testing.T) {
	t.Parallel()
	// A missing executable would report a different error if exec ran first.
	program := filepath.Join(t.TempDir(), "missing")
	p, err := spawn.Start(t.Context(), program, nil, spawn.WithSessionOptions(nil))
	if p != nil {
		_ = p.Close()
	}
	if _, ok := errors.AsType[*expect.ConfigError](err); p != nil || !ok {
		t.Fatalf("started=%t, err=%v", p != nil, err)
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
	p, err := spawn.Start(ctx, "/bin/sh", []string{"-c", "exit 0"}, spawn.WithSessionOptions(opt))
	if p != nil {
		_ = p.Close()
	}
	if p != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("started=%t, err=%v", p != nil, err)
	}
}

func TestStart_OptionSnapshots(t *testing.T) {
	t.Parallel()
	env := []string{"PROMPT=ready"}
	opts := []expect.SessionOption{expect.WithLabel("original")}
	childEnv := spawn.WithEnv(env)
	session := spawn.WithSessionOptions(opts...)
	env[0] = "PROMPT=changed"
	opts[0] = expect.WithLabel("changed")
	p, err := spawn.Start(
		t.Context(),
		"/bin/sh",
		[]string{"-c", `printf '%s' "$PROMPT"`},
		childEnv,
		session,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	r, err := p.Session().Expect(t.Context(), []expect.Case{{Pattern: expect.EOF()}})
	if err != nil || r.Before != "ready" || p.Session().Label() != "original" {
		t.Fatalf("output %q, label %q, err=%v", r.Before, p.Session().Label(), err)
	}
}

func start(ctx context.Context, t *testing.T, script string) *spawn.Process {
	t.Helper()
	p, err := spawn.Start(ctx, "/bin/sh", []string{"-c", script},
		spawn.WithEnv([]string{"PS1=$ ", "TERM=dumb"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func TestStart_Dialogue(t *testing.T) {
	t.Parallel()
	p := start(t.Context(), t, `printf 'Username: '; read u; printf 'hello %s\n' "$u"; exit 3`)
	s := p.Session()
	if _, err := s.Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("Username: ")}}, expect.WithTimeout(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendLine(t.Context(), "ops"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("hello ops")}}, expect.WithTimeout(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Expect(t.Context(), []expect.Case{{Pattern: expect.EOF()}}, expect.WithTimeout(5*time.Second)); err != nil {
		t.Fatalf("hangup is not a clean EOF: %v", err)
	}
	st, err := p.Wait()
	var ee *spawn.ExitError
	if !errors.As(err, &ee) || st.Code != 3 {
		t.Fatalf("wait %+v %v", st, err)
	}
}

func TestStart_CancelHangsUp(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	p := start(ctx, t, `sleep 60`)
	cancel()
	st, _ := p.Wait()
	if st.Success() || st.Signal == "" && st.Code == 0 {
		t.Fatalf("child survived cancel: %+v", st)
	}
}

func TestStart_Terminal(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p, err := spawn.Start(ctx, "/bin/sh", []string{"-c", `stty size; read _; stty size`}, spawn.WithSize(30, 100))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	s := p.Session()
	if _, err := s.Expect(ctx, []expect.Case{{Pattern: expect.Literal("30 100")}}); err != nil {
		t.Fatal(err)
	}
	if err := p.Terminal().SetSize(40, 132); err != nil {
		t.Fatal(err)
	}
	if err := p.Terminal().(spawn.EchoController).SetEcho(false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendLine(ctx, "probe"); err != nil {
		t.Fatal(err)
	}
	if r, err := s.Expect(ctx, []expect.Case{{Pattern: expect.Literal("40 132")}}); err != nil || strings.Contains(r.Before, "probe") {
		t.Fatalf("resize with echo off: before=%q, err=%v", r.Before, err)
	}
}

func TestConsole(t *testing.T) {
	t.Parallel()
	c, err := spawn.NewConsole()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Start(nil); err == nil || c.TTY() == nil {
		t.Fatalf("nil command: %v, slave=%v", err, c.TTY())
	}
	cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", "echo ready")
	if err := c.Start(cmd); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Session().Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("ready")}}, expect.WithTimeout(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if c.TTY() != nil {
		t.Fatal("slave retained after Start")
	}
}

func TestConsole_ConcurrentClose(t *testing.T) {
	t.Parallel()
	c, err := spawn.NewConsole()
	if err != nil {
		t.Fatal(err)
	}
	term := c.Terminal()
	echo := term.(spawn.EchoController)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			<-start
			_ = c.TTY()
			_ = term.SetSize(24, 80)
			_ = echo.SetEcho(false)
			if err := c.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	if c.TTY() != nil || term.SetSize(24, 80) == nil || echo.SetEcho(true) == nil {
		t.Fatal("closed console still exposes a usable terminal")
	}
}

// TestSession_Resize changes the window through the Session and lets the
// child report its new size.
func TestSession_Resize(t *testing.T) {
	t.Parallel()
	p := start(t.Context(), t, `read _; stty size; read _`)
	s := p.Session()
	if err := s.Resize(40, 132); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendLine(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("40 132")}}); err != nil {
		t.Fatal(err)
	}
	_, _ = s.SendLine(t.Context(), "")
}

func TestQuietPTY_Close(t *testing.T) {
	t.Parallel()
	c, err := spawn.NewConsole()
	if err != nil {
		t.Fatal(err)
	}
	p := start(t.Context(), t, "printf ready; read answer")
	if _, err := p.Session().Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("ready")}}); err != nil {
		t.Fatal(err)
	}
	for _, closePTY := range []func() error{c.Session().Close, c.Close, p.Session().Close, p.Close} {
		done := make(chan error, 1)
		go func() { done <- closePTY() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("quiet PTY did not close")
		}
	}
}

func TestStart_AlreadyCanceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	p, err := spawn.Start(ctx, "/bin/sh", []string{"-c", "exit 0"})
	if p != nil {
		_ = p.Close()
	}
	if p != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("started=%t, err=%v", p != nil, err)
	}
}
