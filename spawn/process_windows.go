//go:build windows

package spawn

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/gatework/expect"
)

// Process is a child running on a pseudo console, inside a job that kills
// it and its descendants when closed. It must not be copied.
type Process struct {
	pc      windows.Handle
	proc    windows.Handle
	job     windows.Handle
	pid     int
	s       *expect.Session
	stop    func() bool
	once    sync.Once
	status  ExitStatus
	waitErr error
	closeMu sync.Mutex // guards the handles during Close
	closed  bool
}

// Start runs program with args on a new pseudo console (Windows 10 1809
// or later). Canceling ctx terminates the job; it does not close the
// Session.
func Start(ctx context.Context, program string, args []string, opts ...Option) (*Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	if o.rows > 0x7fff || o.cols > 0x7fff {
		return nil, &expect.ConfigError{Option: "size", Reason: "out of range"}
	}
	c, err := newConPTY(o.rows, o.cols)
	if err != nil {
		return nil, err
	}
	p := &Process{pc: c.pc}
	thread, err := p.createSuspended(program, args, o)
	if err != nil {
		return nil, errors.Join(err, c.close())
	}
	defer windows.CloseHandle(thread)
	_ = windows.CloseHandle(c.inRead)
	_ = windows.CloseHandle(c.outWrite)
	stream := &console{r: os.NewFile(uintptr(c.outRead), "conout"), w: os.NewFile(uintptr(c.inWrite), "conin"), p: p}
	if p.s, err = expect.NewSession(stream, o.session...); err != nil {
		return nil, errors.Join(err, p.terminate(), stream.Close(), p.closeHandles())
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, p.terminate(), p.s.Close(), p.closeHandles())
	}
	if _, err := windows.ResumeThread(thread); err != nil {
		return nil, errors.Join(fmt.Errorf("spawn: resume: %w", err), p.terminate(), p.s.Close(), p.closeHandles())
	}
	p.stop = context.AfterFunc(ctx, func() { _ = p.terminate() })
	return p, nil
}

// Session returns the conversation with the child.
func (p *Process) Session() *expect.Session { return p.s }

// PID returns the child's process ID.
func (p *Process) PID() int { return p.pid }

// Terminal returns the pseudo console controls.
func (p *Process) Terminal() Terminal { return conTerminal{p: p} }

// Wait waits for the child to exit. A non-zero exit is an *ExitError.
func (p *Process) Wait() (ExitStatus, error) {
	p.once.Do(func() {
		if _, err := windows.WaitForSingleObject(p.proc, windows.INFINITE); err != nil {
			p.status, p.waitErr = ExitStatus{Code: -1}, fmt.Errorf("spawn: wait: %w", err)
			return
		}
		var code uint32
		if err := windows.GetExitCodeProcess(p.proc, &code); err != nil {
			p.status, p.waitErr = ExitStatus{Code: -1}, fmt.Errorf("spawn: exit code: %w", err)
			return
		}
		p.status = ExitStatus{Code: int(code)}
		if code != 0 {
			p.waitErr = &ExitError{Status: p.status}
		}
		if p.stop != nil {
			p.stop()
		}
	})
	return p.status, p.waitErr
}

// Close closes the Session and the pseudo console, terminates the job and
// waits for the child.
func (p *Process) Close() error {
	err := p.s.Close()
	_ = p.terminate()
	_, _ = p.Wait()
	return errors.Join(err, p.closeHandles())
}

func (p *Process) closeHandles() error {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	return errors.Join(windows.CloseHandle(p.job), windows.CloseHandle(p.proc))
}

// String identifies the process.
func (p *Process) String() string { return fmt.Sprintf("spawn.Process(%d)", p.pid) }

// createSuspended returns a thread handle owned by Start. User code must
// wait until the job is attached and the session is ready.
func (p *Process) createSuspended(program string, args []string, o options) (windows.Handle, error) {
	attrs, err := windows.NewProcThreadAttributeList(1)
	if err != nil {
		return 0, fmt.Errorf("spawn: attributes: %w", err)
	}
	defer attrs.Delete()
	// The attribute value is the HPCON itself, not a pointer to it.
	hpc := *(*unsafe.Pointer)(unsafe.Pointer(&p.pc))
	if err := attrs.Update(windows.PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, hpc, unsafe.Sizeof(p.pc)); err != nil {
		return 0, fmt.Errorf("spawn: attributes: %w", err)
	}
	si := windows.StartupInfoEx{ProcThreadAttributeList: attrs.List()}
	si.Cb = uint32(unsafe.Sizeof(si))
	// Leave all three handles null so ConPTY supplies them even when
	// the host's standard streams are redirected (for example, go test).
	// https://github.com/microsoft/terminal/discussions/15814
	si.Flags = windows.STARTF_USESTDHANDLES
	cmdline, err := windows.UTF16PtrFromString(windows.ComposeCommandLine(append([]string{program}, args...)))
	if err != nil {
		return 0, fmt.Errorf("spawn: command line: %w", err)
	}
	var dir *uint16
	if o.dir != "" {
		if dir, err = windows.UTF16PtrFromString(o.dir); err != nil {
			return 0, fmt.Errorf("spawn: dir: %w", err)
		}
	}
	env, err := environmentBlock(o.env)
	if err != nil {
		return 0, err
	}
	var pi windows.ProcessInformation
	flags := uint32(windows.EXTENDED_STARTUPINFO_PRESENT | windows.CREATE_UNICODE_ENVIRONMENT | windows.CREATE_SUSPENDED)
	if err := windows.CreateProcess(nil, cmdline, nil, nil, false, flags, unsafe.SliceData(env), dir, &si.StartupInfo, &pi); err != nil {
		return 0, fmt.Errorf("spawn: start %s: %w", program, err)
	}
	p.proc, p.pid = pi.Process, int(pi.ProcessId)
	if p.job, err = killOnCloseJob(pi.Process); err != nil {
		return 0, errors.Join(err, windows.TerminateProcess(pi.Process, 1),
			windows.CloseHandle(pi.Thread), windows.CloseHandle(pi.Process))
	}
	return pi.Thread, nil
}

func (p *Process) terminate() error {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed || p.job == 0 {
		return nil
	}
	return windows.TerminateJobObject(p.job, 1)
}

func killOnCloseJob(proc windows.Handle) (windows.Handle, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return 0, fmt.Errorf("spawn: job: %w", err)
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info))); err != nil {
		_ = windows.CloseHandle(job)
		return 0, fmt.Errorf("spawn: job limits: %w", err)
	}
	if err := windows.AssignProcessToJobObject(job, proc); err != nil {
		_ = windows.CloseHandle(job)
		return 0, fmt.Errorf("spawn: job assign: %w", err)
	}
	return job, nil
}

func environmentBlock(env []string) ([]uint16, error) {
	if env == nil {
		return nil, nil
	}
	var block []uint16
	for _, entry := range env {
		encoded, err := windows.UTF16FromString(entry)
		if err != nil {
			return nil, fmt.Errorf("spawn: environment: %w", err)
		}
		block = append(block, encoded...)
	}
	if len(block) == 0 {
		block = append(block, 0)
	}
	block = append(block, 0)
	return block, nil
}

// conPTY is a pseudo console with its pipe ends.
type conPTY struct {
	pc                windows.Handle
	inRead, inWrite   windows.Handle
	outRead, outWrite windows.Handle
}

func newConPTY(rows, cols int) (*conPTY, error) {
	c := &conPTY{}
	if err := windows.CreatePipe(&c.inRead, &c.inWrite, nil, 0); err != nil {
		return nil, fmt.Errorf("spawn: pipe: %w", err)
	}
	if err := windows.CreatePipe(&c.outRead, &c.outWrite, nil, 0); err != nil {
		_ = windows.CloseHandle(c.inRead)
		_ = windows.CloseHandle(c.inWrite)
		return nil, fmt.Errorf("spawn: pipe: %w", err)
	}
	size := windows.Coord{X: int16(cols), Y: int16(rows)}
	if err := windows.CreatePseudoConsole(size, c.inRead, c.outWrite, 0, &c.pc); err != nil {
		_ = c.closePipes()
		return nil, fmt.Errorf("spawn: pseudo console: %w", err)
	}
	return c, nil
}

func (c *conPTY) closePipes() error {
	return errors.Join(windows.CloseHandle(c.inRead), windows.CloseHandle(c.inWrite),
		windows.CloseHandle(c.outRead), windows.CloseHandle(c.outWrite))
}

func (c *conPTY) close() error {
	windows.ClosePseudoConsole(c.pc)
	return c.closePipes()
}

// console owns the host ends of the pseudo console's pipes. The session
// may stop reading on backpressure, so disconnect the pipes before asking
// the console host to shut down and flush its last output.
type console struct {
	r, w *os.File
	p    *Process
	once sync.Once
	err  error
}

func (c *console) Read(b []byte) (int, error)  { return c.r.Read(b) }
func (c *console) Write(b []byte) (int, error) { return c.w.Write(b) }

func (c *console) Close() error {
	c.once.Do(func() {
		c.err = errors.Join(c.r.Close(), c.w.Close())
		c.p.closeMu.Lock()
		pc := c.p.pc
		c.p.pc = 0
		c.p.closeMu.Unlock()
		windows.ClosePseudoConsole(pc)
	})
	return c.err
}

type conTerminal struct{ p *Process }

func (t conTerminal) SetSize(rows, cols int) error {
	if rows <= 0 || cols <= 0 || rows > 0x7fff || cols > 0x7fff {
		return &expect.ConfigError{Option: "size", Reason: "out of range"}
	}
	t.p.closeMu.Lock()
	defer t.p.closeMu.Unlock()
	if t.p.pc == 0 {
		return expect.ErrClosed
	}
	return windows.ResizePseudoConsole(t.p.pc, windows.Coord{X: int16(cols), Y: int16(rows)})
}
