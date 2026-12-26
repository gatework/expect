//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package expect_test

import (
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"
	"golang.org/x/term"

	"github.com/gatework/expect"
)

// The test must not call tty.Fd to inspect flags. It can clear O_NONBLOCK.
func terminalFlags(t *testing.T, tty *os.File) int {
	t.Helper()
	conn, err := tty.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var flags int
	if e := conn.Control(func(fd uintptr) {
		flags, err = unix.FcntlInt(fd, unix.F_GETFL, 0)
	}); e != nil {
		t.Fatal(e)
	}
	if err != nil {
		t.Fatal(err)
	}
	return flags
}

func TestInteractTerminal_CookedInput(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"output case", "session rule"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			master, tty, err := pty.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer master.Close()
			defer tty.Close()
			if name == "output case" {
				// Also exercise a terminal already switched to blocking mode.
				_ = tty.Fd()
			}
			flags := terminalFlags(t, tty)
			// Closing the master bounds even a blocked read by the handler.
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			stop := context.AfterFunc(ctx, func() { _ = master.Close() })
			defer stop()
			s, peer := pipe(t)
			ask := lit("ask", "?")
			ask.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
				if got := terminalFlags(t, tty); got != flags {
					t.Fatalf("callback flags = %d, want %d", got, flags)
				}
				const answer = "answer\n"
				if _, err := io.WriteString(master, answer); err != nil {
					t.Fatal(err)
				}
				buf := make([]byte, len(answer))
				if _, err := io.ReadFull(tty, buf); err != nil || string(buf) != answer {
					t.Fatalf("callback read %q, %v", buf, err)
				}
				// A handler may use Fd and switch the terminal to blocking mode.
				_ = tty.Fd()
				// Leave an operator key for the raw reader on resume.
				_, err := io.WriteString(master, "!")
				return expect.Continue, err
			}
			var resumed bool
			key := lit("done", "!")
			key.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
				resumed = true
				return expect.Return, nil
			}
			opts := []expect.InteractOption{expect.WithInteractCookedCallbacks(), expect.WithInteractInputCases(key)}
			if name == "output case" {
				opts = append(opts, expect.WithInteractOutputCases(ask))
			} else if err := s.SetRules([]expect.Case{ask}, nil); err != nil {
				t.Fatal(err)
			}
			peer.say("?")
			if err := s.InteractTerminal(ctx, tty, io.Discard, opts...); err != nil || !resumed {
				t.Fatalf("resumed = %v, err = %v", resumed, err)
			}
			if got := terminalFlags(t, tty); got != flags {
				t.Fatalf("final flags = %d, want %d", got, flags)
			}
		})
	}
}

func TestInteractTerminal_CloseDuringCallback(t *testing.T) {
	t.Parallel()
	master, tty, err := pty.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer master.Close()
	defer tty.Close()
	conn, err := tty.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	s, peer := pipe(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ask := lit("ask", "?")
	ask.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		// Close waits for outstanding RawConn.Control calls. A callback
		// must not be running inside one.
		done := make(chan error, 1)
		go func() { done <- tty.Close() }()
		select {
		case err := <-done:
			return expect.Return, err
		case <-ctx.Done():
			t.Fatal("Close blocked during callback")
			return expect.Return, ctx.Err()
		}
	}
	peer.say("?")
	err = s.InteractTerminal(ctx, tty, io.Discard, expect.WithInteractCookedCallbacks(), expect.WithInteractOutputCases(ask))
	// RawConn may report a different error from File.Close.
	if cause := conn.Control(func(uintptr) {}); cause == nil || !errors.Is(err, cause) {
		t.Fatalf("expected closed terminal during restoration, got %v", err)
	}
}

func TestInteractTerminal_Restore(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		cooked bool
		fault  bool
	}{
		{"cooked callback", true, false},
		{"final restore fails", false, true},
		{"resume raw fails", true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			master, tty, err := pty.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer master.Close()
			defer tty.Close()
			fd := int(tty.Fd())
			state, err := term.GetState(fd)
			if err != nil {
				t.Fatal(err)
			}
			flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
			if err != nil {
				t.Fatal(err)
			}
			s, peer := pipe(t)
			peer.say("ready")
			handlerErr := errors.New("handler failed")
			c := lit("ready", "ready")
			c.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
				if got, err := term.GetState(fd); err != nil || (*got == *state) != tt.cooked {
					t.Fatalf("callback terminal state, cooked=%v, err=%v", tt.cooked, err)
				}
				if tt.fault {
					// Replace the borrowed descriptor atomically so the original
					// number cannot be reused by another parallel test.
					null, err := os.Open(os.DevNull)
					if err != nil {
						t.Fatal(err)
					}
					defer null.Close()
					if err := unix.Dup2(int(null.Fd()), fd); err != nil {
						t.Fatal(err)
					}
				}
				return expect.Return, handlerErr
			}
			opts := []expect.InteractOption{expect.WithInteractOutputCases(c)}
			if tt.cooked {
				opts = append(opts, expect.WithInteractCookedCallbacks())
			}
			err = s.InteractTerminal(t.Context(), tty, io.Discard, opts...)
			if !errors.Is(err, handlerErr) {
				t.Fatalf("lost handler error: %v", err)
			}
			if tt.fault {
				// The ioctl error for /dev/null varies by operating system.
				if cause := term.Restore(fd, state); cause == nil || !errors.Is(err, cause) {
					t.Fatalf("restore failure %v missing from %v", cause, err)
				}
				if tt.cooked {
					if _, cause := term.MakeRaw(fd); cause == nil || !errors.Is(err, cause) {
						t.Fatalf("raw mode failure %v missing from %v", cause, err)
					}
				}
				return
			}
			if got, err := term.GetState(fd); err != nil || *got != *state {
				t.Fatalf("terminal state changed: %v", err)
			}
			if got, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0); err != nil || got != flags {
				t.Fatalf("terminal flags = %d, %v, want %d", got, err, flags)
			}
		})
	}
}
