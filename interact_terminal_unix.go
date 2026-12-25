//go:build unix

package expect

import (
	"context"
	"io"
	"os"
	"os/signal"
	"sync"

	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

// InteractTerminal is Interact on an operator terminal, typically
// os.Stdin: it switches the terminal to raw mode and restores it on
// return. input is borrowed: Interact reads a duplicate descriptor, which
// it closes, so input stays open. Terminal restoration failures are
// returned alongside any interaction error.
func (s *Session) InteractTerminal(ctx context.Context, input *os.File, output io.Writer, opts ...InteractOption) (err error) {
	o, err := applyInteractOptions(opts)
	if err != nil {
		return err
	}
	if input == nil || isNil(output) {
		return configError("interact", "nil terminal or output")
	}
	l, mo, err := s.admitInteract(ctx, o)
	if err != nil {
		return err
	}
	defer l.release()
	fd := int(input.Fd())
	state, err := term.MakeRaw(fd)
	if err != nil {
		return &ConfigError{Option: "interact terminal", Reason: "not a terminal", Cause: err}
	}
	defer func() { err = joinInteractionError(err, "restore terminal", term.Restore(fd, state)) }()
	dup, err := duplicate(fd)
	if err != nil {
		return err
	}
	if o.cooked {
		o.input = cookedCases(o.input, fd, state)
		o.output = cookedCases(o.output, fd, state)
	}
	stop := s.followWindow(fd)
	defer stop()
	return s.interact(ctx, l, dup, output, o, mo)
}

// followWindow passes the operator terminal's size to the peer now and on
// every SIGWINCH until stop, when the transport can resize.
func (s *Session) followWindow(fd int) (stop func()) {
	if _, ok := s.t.(Resizer); !ok {
		return func() {}
	}
	resize := func() {
		if cols, rows, err := term.GetSize(fd); err == nil {
			_ = s.Resize(rows, cols)
		}
	}
	resize()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, unix.SIGWINCH)
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-sig:
				resize()
			case <-done:
				return
			}
		}
	})
	return func() {
		signal.Stop(sig)
		close(done)
		wg.Wait()
	}
}

// duplicate returns a pollable duplicate of fd so that closing it
// interrupts a blocked read without closing fd. The shared non-blocking
// flag is restored when the duplicate is closed.
func duplicate(fd int) (*restoringFile, error) {
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil {
		return nil, &ConfigError{Option: "interact terminal", Reason: "fcntl", Cause: err}
	}
	d, err := unix.Dup(fd)
	if err != nil {
		return nil, &ConfigError{Option: "interact terminal", Reason: "dup", Cause: err}
	}
	if err := unix.SetNonblock(d, true); err != nil {
		err = joinInteractionError(err, "close duplicate", unix.Close(d))
		return nil, &ConfigError{Option: "interact terminal", Reason: "nonblock", Cause: err}
	}
	return &restoringFile{File: os.NewFile(uintptr(d), "interact"), fd: fd, flags: flags}, nil
}

// restoringFile closes a duplicate and restores the original flags.
type restoringFile struct {
	*os.File

	fd    int
	flags int
}

func (f *restoringFile) Close() error {
	err := f.File.Close()
	_, flagsErr := unix.FcntlInt(uintptr(f.fd), unix.F_SETFL, f.flags)
	return joinInteractionError(err, "restore descriptor flags", flagsErr)
}

// cookedCases wraps handlers so that they run with the terminal restored.
func cookedCases(cases []Case, fd int, state *term.State) []Case {
	out := make([]Case, len(cases))
	for i, c := range cases {
		out[i] = c
		if h := c.Handler; h != nil {
			out[i].Handler = func(ctx context.Context, s *Session, r Result) (act Action, err error) {
				if err := term.Restore(fd, state); err != nil {
					return Return, &streamError{op: "interact: restore callback terminal", cause: err}
				}
				defer func() {
					_, rawErr := term.MakeRaw(fd)
					err = joinInteractionError(err, "resume raw mode", rawErr)
				}()
				return h(ctx, s, r)
			}
		}
	}
	return out
}
