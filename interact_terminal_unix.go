//go:build unix

package expect

import (
	"context"
	"errors"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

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
	conn, err := input.SyscallConn()
	if err != nil {
		return &ConfigError{Option: "interact terminal", Reason: "descriptor", Cause: err}
	}
	tty := terminal{conn}
	state, err := tty.makeRaw()
	if err != nil {
		return &ConfigError{Option: "interact terminal", Reason: "not a terminal", Cause: err}
	}
	defer func() { err = joinInteractionError(err, "restore terminal", tty.restore(state)) }()
	dup, err := tty.duplicate()
	if err != nil {
		return err
	}
	if o.cooked {
		dup.state = state
		dup.reading = make(chan struct{}, 1)
		l.wrapHandler = dup.cooked
	}
	stop := s.followWindow(tty)
	defer stop()
	return s.interact(ctx, l, dup, output, o, mo)
}

// terminal borrows the operator's file without File.Fd switching it to
// blocking mode. Keep each descriptor reference local to its system calls:
// holding it across reads or handlers could block a concurrent Close.
type terminal struct{ conn syscall.RawConn }

func (t terminal) control(op func(int) error) error {
	var err error
	if e := t.conn.Control(func(fd uintptr) { err = op(int(fd)) }); e != nil {
		return e
	}
	return err
}

func (t terminal) makeRaw() (*term.State, error) {
	var state *term.State
	err := t.control(func(fd int) error {
		var err error
		state, err = term.MakeRaw(fd)
		return err
	})
	return state, err
}

func (t terminal) restore(state *term.State) error {
	return t.control(func(fd int) error { return term.Restore(fd, state) })
}

func (t terminal) setFlags(flags int) error {
	return t.control(func(fd int) error {
		_, err := unix.FcntlInt(uintptr(fd), unix.F_SETFL, flags)
		return err
	})
}

// followWindow passes the operator terminal's size to the peer now and on
// every SIGWINCH until stop, when the transport can resize.
func (s *Session) followWindow(tty terminal) (stop func()) {
	if _, ok := s.t.(Resizer); !ok {
		return func() {}
	}
	resize := func() {
		var cols, rows int
		err := tty.control(func(fd int) error {
			var err error
			cols, rows, err = term.GetSize(fd)
			return err
		})
		if err == nil {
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

// duplicate returns a pollable duplicate so that closing it interrupts
// a blocked read without closing the terminal. The shared non-blocking
// flag is restored when the duplicate is closed.
func (t terminal) duplicate() (*restoringFile, error) {
	var flags, d int
	err := t.control(func(fd int) error {
		var err error
		flags, err = unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
		if err != nil {
			return err
		}
		d, err = dupCloseOnExec(fd)
		return err
	})
	if err != nil {
		return nil, &ConfigError{Option: "interact terminal", Reason: "dup", Cause: err}
	}
	if err := unix.SetNonblock(d, true); err != nil {
		err = joinInteractionError(err, "close duplicate", unix.Close(d))
		return nil, &ConfigError{Option: "interact terminal", Reason: "nonblock", Cause: err}
	}
	return &restoringFile{File: os.NewFile(uintptr(d), "interact"), tty: t, flags: flags}, nil
}

func dupCloseOnExec(fd int) (int, error) {
	if syscall.F_DUPFD_CLOEXEC != 0 {
		return unix.FcntlInt(uintptr(fd), syscall.F_DUPFD_CLOEXEC, 0)
	}
	// AIX has no atomic close-on-exec duplication.
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	d, err := unix.Dup(fd)
	if err == nil {
		unix.CloseOnExec(d)
	}
	return d, err
}

// restoringFile closes a duplicate and restores the original flags.
type restoringFile struct {
	*os.File

	tty     terminal
	flags   int
	state   *term.State
	reading chan struct{} // exclusive access for a read or a cooked handler
}

func (f *restoringFile) Read(p []byte) (int, error) {
	if f.state == nil {
		return f.File.Read(p)
	}
	for {
		f.reading <- struct{}{}
		n, err := f.File.Read(p)
		<-f.reading
		if n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
			return n, err
		}
		// A cooked callback interrupted the read. Retry after handoff.
	}
}

func (f *restoringFile) Close() error {
	err := f.File.Close()
	return joinInteractionError(err, "restore descriptor flags", f.tty.setFlags(f.flags))
}

// cooked interrupts the duplicate's read before handing the original
// terminal to h. Both descriptors share their non-blocking flag.
func (f *restoringFile) cooked(h Handler) Handler {
	return func(ctx context.Context, s *Session, r Result) (act Action, err error) {
		if err := f.SetReadDeadline(time.Now()); err != nil {
			return Return, streamFailure("interact: pause terminal input", err)
		}
		f.reading <- struct{}{}
		defer func() { <-f.reading }()
		if err := f.tty.restore(f.state); err != nil {
			err = streamFailure("interact: restore callback terminal", err)
			return Return, joinInteractionError(err, "resume terminal input", f.SetReadDeadline(time.Time{}))
		}
		defer func() { err = joinInteractionError(err, "resume raw mode", f.resumeRaw()) }()
		if err := f.tty.setFlags(f.flags); err != nil {
			return Return, streamFailure("interact: restore callback flags", err)
		}
		return h(ctx, s, r)
	}
}

// resumeRaw makes the duplicate pollable again before allowing a new
// read. A blocking read could prevent the reader from shutting down.
func (f *restoringFile) resumeRaw() error {
	_, err := f.tty.makeRaw()
	if e := unix.SetNonblock(int(f.Fd()), true); e != nil {
		return errors.Join(err, e)
	}
	return errors.Join(err, f.SetReadDeadline(time.Time{}))
}
