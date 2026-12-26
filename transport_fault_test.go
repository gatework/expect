package expect_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

type faultStream struct {
	*chunkConn
	phase  string
	kind   expect.CallbackFailure
	writes int
	cancel context.CancelFunc
}

func (c *faultStream) Read(p []byte) (int, error) {
	c.fault("read")
	return c.chunkConn.Read(p)
}

func (c *faultStream) Write(p []byte) (int, error) {
	c.writes++
	if c.phase == "interrupt" {
		c.cancel()
		<-c.closed
	}
	if c.writes == 2 {
		c.fault("write")
	}
	return len(p), nil
}

func (c *faultStream) Close() error {
	err := c.chunkConn.Close()
	c.fault("close")
	return err
}

func (c *faultStream) SetWriteDeadline(d time.Time) error {
	if d.IsZero() {
		c.fault("reset")
	} else if d.Before(time.Now()) {
		c.fault("interrupt")
	}
	return nil
}

func (c *faultStream) fault(phase string) {
	if c.phase != phase {
		return
	}
	if c.kind == expect.CallbackExited {
		runtime.Goexit()
	}
	panic("PRIVATE")
}

func TestTransportDeadlineFaults(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"interrupt", "reset"} {
		for _, kind := range []expect.CallbackFailure{expect.CallbackExited, expect.CallbackPanicked} {
			t.Run(phase+"/"+string(kind), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					c := &faultStream{chunkConn: newChunkConn(nil), phase: phase, kind: kind, cancel: cancel}
					s, err := expect.NewSession(c, expect.WithWriteTimeout(time.Minute))
					if err != nil {
						t.Fatal(err)
					}
					defer s.Close()
					done := make(chan struct{})
					go func() {
						defer close(done)
						_, _ = s.Send(ctx, "abc")
					}()
					<-done
					we, failed := errors.AsType[*expect.WriteError](s.Err())
					ce, aborted := errors.AsType[*expect.CallbackError](s.Err())
					if !failed || !aborted || we.Written != 3 || ce.Kind != kind || s.Stats().Sent != 3 || c.writes != 1 {
						t.Fatalf("failed deadline lost write evidence: %v", s.Err())
					}
				})
			})
		}
	}
}

func TestTransportFaults(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"read", "write", "close"} {
		for _, kind := range []expect.CallbackFailure{expect.CallbackExited, expect.CallbackPanicked} {
			t.Run(phase+"/"+string(kind), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					c := &faultStream{chunkConn: newChunkConn(nil), phase: phase, kind: kind}
					s, err := expect.NewSession(c)
					if err != nil {
						t.Fatal(err)
					}
					defer s.Close()
					if phase == "write" {
						done := make(chan struct{})
						go func() {
							defer close(done)
							_, _ = s.SendPaced(t.Context(), "abc", func(int) time.Duration { return 0 })
						}()
						<-done
						if we, ok := errors.AsType[*expect.WriteError](s.Err()); !ok || we.Written != 1 || s.Stats().Sent != 1 || c.writes != 2 {
							t.Fatalf("lost incomplete send: %v; confirmed=%d, writes=%d", s.Err(), s.Stats().Sent, c.writes)
						}
					}
					if phase == "close" {
						err = s.Close()
					} else {
						synctest.Wait()
						select {
						case <-s.Done():
						default:
							t.Fatal("session still live after transport exit")
						}
						err = s.Err()
					}
					if ce, ok := errors.AsType[*expect.CallbackError](err); !ok || ce.Kind != kind || strings.Contains(err.Error(), "PRIVATE") {
						t.Fatalf("unsafe or missing cause: %v", err)
					}
					if _, err := s.Send(context.Background(), "again"); !errors.Is(err, expect.ErrClosed) {
						t.Fatalf("second send: %v", err)
					}
					if e := s.Close(); phase == "close" && !errors.Is(e, err) {
						t.Fatal("changed close result")
					}
				})
			})
		}
	}
}
