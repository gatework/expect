//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package spawn

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"

	"github.com/creack/pty"
	"golang.org/x/term"

	"github.com/gatework/expect"
)

// Console is a PTY with a Session on its master side, for a command the
// caller builds and owns (exec.Cmd): the caller cancels and Waits it.
// Close closes the Session and both PTY ends, leaving the command to the
// caller. Its methods are safe for concurrent use. Do not copy a Console.
type Console struct {
	master *os.File
	s      *expect.Session
	mu     sync.Mutex // guards the slave through Start and Close
	tty    *os.File
}

// NewConsole opens a PTY and its Session; WithDir and WithEnv do not
// apply. On failure everything acquired is closed.
func NewConsole(opts ...Option) (*Console, error) {
	o, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	return newConsole(o)
}

// newConsole prepares the terminal and session before starting a child.
func newConsole(o options) (*Console, error) {
	master, tty, err := pty.Open()
	if err != nil {
		return nil, fmt.Errorf("spawn: open pty: %w", err)
	}
	c := &Console{master: master, tty: tty}
	if err := pty.Setsize(master, &pty.Winsize{Rows: uint16(o.rows), Cols: uint16(o.cols)}); err != nil {
		return nil, errors.Join(fmt.Errorf("spawn: size: %w", err), c.closeFiles())
	}
	if o.raw {
		if _, err := term.MakeRaw(int(tty.Fd())); err != nil {
			return nil, errors.Join(fmt.Errorf("spawn: raw mode: %w", err), c.closeFiles())
		}
	}
	pollable, err := pollableMaster(master)
	if err != nil {
		return nil, errors.Join(err, c.closeFiles())
	}
	c.master = pollable
	if c.s, err = expect.NewSession(&terminal{File: pollable}, o.session...); err != nil {
		return nil, errors.Join(err, c.closeFiles())
	}
	return c, nil
}

// Start runs cmd as the leader of a new session with the PTY as its
// controlling terminal and standard streams. The parent's copy of the
// slave is then closed so that the Session sees EOF when the command
// exits; TTY returns nil afterwards. On failure Start leaves no running
// child for the caller to reap.
func (c *Console) Start(cmd *exec.Cmd) error {
	if cmd == nil {
		return &expect.ConfigError{Option: "console", Reason: "nil command"}
	}
	tty, err := c.start(cmd)
	if err != nil {
		return err
	}
	if err := tty.Close(); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return fmt.Errorf("spawn: close slave: %w", err)
	}
	return nil
}

// Session returns the conversation over the PTY.
func (c *Console) Session() *expect.Session { return c.s }

// TTY returns the borrowed slave until Start or Close closes it.
func (c *Console) TTY() *os.File {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tty
}

// Terminal returns the PTY controls; it also implements EchoController.
func (c *Console) Terminal() Terminal { return &terminal{File: c.master} }

// Close closes the Session and both PTY ends.
func (c *Console) Close() error { return errors.Join(c.closeTTY(), c.s.Close()) }

// String identifies the console.
func (c *Console) String() string { return "spawn.Console" }

// start hands the parent's copy to Start only after the child starts.
// Do not hold mu while reaping a failed child.
func (c *Console) start(cmd *exec.Cmd) (*os.File, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tty == nil {
		return nil, &expect.ConfigError{Option: "console", Reason: "already started or closed"}
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = c.tty, c.tty, c.tty
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setsid, cmd.SysProcAttr.Setctty, cmd.SysProcAttr.Ctty = true, true, 0
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("spawn: start: %w", err)
	}
	tty := c.tty
	c.tty = nil
	return tty, nil
}

func (c *Console) closeTTY() error {
	c.mu.Lock()
	tty := c.tty
	c.tty = nil
	c.mu.Unlock()
	if tty == nil {
		return nil
	}
	return tty.Close()
}

func (c *Console) closeFiles() error { return errors.Join(c.master.Close(), c.closeTTY()) }
