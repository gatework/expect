//go:build darwin || freebsd || netbsd || openbsd || dragonfly

package spawn

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sys/unix"
)

const (
	ioctlGetTermios = unix.TIOCGETA
	ioctlSetTermios = unix.TIOCSETA
)

// Break holds the line in break state for d.
func (t *terminal) Break(ctx context.Context, d time.Duration) error {
	if err := t.control(func(fd int) error { return unix.IoctlSetInt(fd, unix.TIOCSBRK, 0) }); err != nil {
		return err
	}
	err := sleep(ctx, d)
	return errors.Join(err, t.control(func(fd int) error { return unix.IoctlSetInt(fd, unix.TIOCCBRK, 0) }))
}
