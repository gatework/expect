//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package spawn

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/gatework/expect"
)

// hangupGrace is how long a cancelled child may take to exit after SIGHUP.
const hangupGrace = 2 * time.Second

// Process is a child running on a terminal. It must not be copied.
type Process struct {
	cmd     *exec.Cmd
	pty     *os.File
	s       *expect.Session
	stop    func() bool
	killMu  sync.Mutex // guards kill and exited
	exited  bool
	kill    *time.Timer
	once    sync.Once
	status  ExitStatus
	waitErr error
}

// Start runs program with args on a new terminal and returns its Process.
// Canceling ctx hangs up the child; it does not close the Session.
func Start(ctx context.Context, program string, args []string, opts ...Option) (*Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(program, args...) //nolint:noctx // cancellation hangs up the process group below
	cmd.Dir, cmd.Env = o.dir, o.env
	c, err := newConsole(o)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	if err := c.Start(cmd); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	p := &Process{cmd: cmd, pty: c.master, s: c.s}
	p.stop = context.AfterFunc(ctx, p.hangup)
	return p, nil
}

// Session returns the conversation with the child.
func (p *Process) Session() *expect.Session { return p.s }

// PID returns the child's process ID.
func (p *Process) PID() int { return p.cmd.Process.Pid }

// Terminal returns the child's terminal; it also implements
// EchoController.
func (p *Process) Terminal() Terminal { return &terminal{File: p.pty} }

// Wait waits for the child to exit. A non-zero exit is an *ExitError.
// Repeated calls return the same result.
func (p *Process) Wait() (ExitStatus, error) {
	p.once.Do(func() {
		err := p.cmd.Wait()
		p.stop()
		p.killMu.Lock()
		p.exited = true
		if p.kill != nil {
			p.kill.Stop()
		}
		p.killMu.Unlock()
		p.status, p.waitErr = exitStatus(p.cmd.ProcessState), err
		if _, ok := errors.AsType[*exec.ExitError](err); ok {
			p.waitErr = &ExitError{Status: p.status}
		}
	})
	return p.status, p.waitErr
}

// Close closes the Session and the terminal, which hangs up the child,
// and waits for it to exit. It returns the close error, not the exit
// status; use Wait for that.
func (p *Process) Close() error {
	err := p.s.Close()
	p.hangup()
	_, _ = p.Wait()
	return err
}

// String identifies the process.
func (p *Process) String() string { return fmt.Sprintf("spawn.Process(%d)", p.PID()) }

// hangup sends SIGHUP to the child's process group and SIGKILL to the
// child after a grace period.
func (p *Process) hangup() {
	p.killMu.Lock()
	defer p.killMu.Unlock()
	// Close may follow Wait after the process group ID has been reused.
	if p.exited || p.kill != nil {
		return
	}
	_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGHUP)
	p.kill = time.AfterFunc(hangupGrace, func() { _ = p.cmd.Process.Kill() })
}

func exitStatus(ps *os.ProcessState) ExitStatus {
	if ps == nil {
		return ExitStatus{Code: -1}
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return ExitStatus{Code: -1, Signal: ws.Signal().String()}
	}
	return ExitStatus{Code: ps.ExitCode()}
}

// terminal is the PTY master: the Session's transport and the Terminal.
type terminal struct{ *os.File }

var (
	_ Terminal       = (*terminal)(nil)
	_ EchoController = (*terminal)(nil)
	_ expect.Breaker = (*terminal)(nil)
)

// Read reports the hangup of the slave side, which Linux signals as EIO,
// as io.EOF.
func (t *terminal) Read(b []byte) (int, error) {
	n, err := t.File.Read(b)
	if errors.Is(err, syscall.EIO) {
		err = io.EOF
	}
	return n, err
}

func (t *terminal) SetSize(rows, cols int) error {
	if rows <= 0 || cols <= 0 || rows > 0xffff || cols > 0xffff {
		return &expect.ConfigError{Option: "size", Reason: "out of range"}
	}
	return t.control(func(fd int) error {
		return unix.IoctlSetWinsize(fd, unix.TIOCSWINSZ, &unix.Winsize{Row: uint16(rows), Col: uint16(cols)})
	})
}

func (t *terminal) SetEcho(enabled bool) error {
	return t.control(func(fd int) error { return setEcho(fd, enabled) })
}

// control pins the master for the ioctl while Close may run concurrently.
func (t *terminal) control(op func(int) error) error {
	conn, err := t.SyscallConn()
	if err != nil {
		return err
	}
	if e := conn.Control(func(fd uintptr) { err = op(int(fd)) }); e != nil {
		return e
	}
	return err
}

// pollableMaster replaces the original master with a nonblocking File so
// the Go poller can interrupt a quiet Read when the session closes.
func pollableMaster(f *os.File) (*os.File, error) {
	fd, err := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	if err = unix.SetNonblock(fd, true); err != nil {
		return nil, errors.Join(err, unix.Close(fd))
	}
	master := os.NewFile(uintptr(fd), f.Name())
	if err = master.SetDeadline(time.Time{}); err != nil {
		return nil, errors.Join(err, master.Close())
	}
	if err = f.Close(); err != nil {
		return nil, errors.Join(err, master.Close())
	}
	return master, nil
}
