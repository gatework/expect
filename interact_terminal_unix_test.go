//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package expect_test

import (
	"context"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"
	"golang.org/x/term"

	"github.com/gatework/expect"
)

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
