//go:build unix

package expect

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

type invalidTerminal struct{ syscall.RawConn }

func (invalidTerminal) Control(func(uintptr)) error { return unix.EBADF }

func TestDuplicate_CloseOnExec(t *testing.T) {
	t.Parallel()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	conn, err := r.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	dup, err := (terminal{conn}).duplicate()
	if err != nil {
		t.Fatal(err)
	}
	defer dup.Close()
	flags, err := unix.FcntlInt(dup.Fd(), unix.F_GETFD, 0)
	if err != nil || flags&unix.FD_CLOEXEC == 0 {
		t.Fatalf("duplicate descriptor flags = %d, err = %v", flags, err)
	}
}

func TestRestoringFile_RestoreFailureSkipsHandler(t *testing.T) {
	t.Parallel()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	f := &restoringFile{File: r, tty: terminal{invalidTerminal{}}, state: &term.State{}, reading: make(chan struct{}, 1)}
	h := f.cooked(func(context.Context, *Session, Result) (Action, error) {
		t.Fatal("handler ran without restoring cooked mode")
		return Return, nil
	})
	if _, err := h(t.Context(), nil, Result{}); !errors.Is(err, unix.EBADF) {
		t.Fatalf("restore error = %v", err)
	}
}

func TestRestoringFile_ClosePreservesBothFailures(t *testing.T) {
	t.Parallel()
	file, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	f := &restoringFile{File: file, tty: terminal{invalidTerminal{}}}
	if err := f.Close(); !errors.Is(err, os.ErrClosed) || !errors.Is(err, unix.EBADF) {
		t.Fatalf("lost close or flag restoration error: %v", err)
	}
}
