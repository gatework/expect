//go:build unix

package expect

import (
	"context"
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

func TestCookedCases_RestoreFailureSkipsHandler(t *testing.T) {
	t.Parallel()
	cases := cookedCases([]Case{{Handler: func(context.Context, *Session, Result) (Action, error) {
		t.Fatal("handler ran without restoring cooked mode")
		return Return, nil
	}}}, -1, &term.State{})
	if _, err := cases[0].Handler(t.Context(), nil, Result{}); !errors.Is(err, unix.EBADF) {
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
	f := &restoringFile{File: file, fd: -1}
	if err := f.Close(); !errors.Is(err, os.ErrClosed) || !errors.Is(err, unix.EBADF) {
		t.Fatalf("lost close or flag restoration error: %v", err)
	}
}
