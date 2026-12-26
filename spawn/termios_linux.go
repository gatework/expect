//go:build linux

package spawn

import (
	"context"
	"time"

	"golang.org/x/sys/unix"
)

const (
	ioctlGetTermios = unix.TCGETS
	ioctlSetTermios = unix.TCSETS
)

// Break asserts a break with TCSBRK; Linux chooses its duration
// (0.25 to 0.5 s), so d only delays the return.
func (t *terminal) Break(ctx context.Context, d time.Duration) error {
	if err := t.control(func(fd int) error { return unix.IoctlSetInt(fd, unix.TCSBRK, 0) }); err != nil {
		return err
	}
	return sleep(ctx, d)
}
