package expect_test

import (
	"context"
	"errors"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

type controlStream struct {
	net.Conn
	action        func() error
	calls, closes atomic.Int32
}

func (c *controlStream) Break(context.Context, time.Duration) error {
	c.calls.Add(1)
	return c.action()
}
func (c *controlStream) SetSize(int, int) error { c.calls.Add(1); return c.action() }
func (c *controlStream) Close() error           { c.closes.Add(1); return c.Conn.Close() }

func controls(t *testing.T, action func() error) (*expect.Session, *controlStream, net.Conn) {
	t.Helper()
	local, remote := net.Pipe()
	c := &controlStream{Conn: local, action: action}
	s, err := expect.NewSession(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(); _ = remote.Close() })
	return s, c, remote
}

func TestControlFaults(t *testing.T) {
	t.Parallel()
	for _, kind := range []expect.CallbackFailure{expect.CallbackPanicked, expect.CallbackExited} {
		for _, op := range []string{"resize", "break"} {
			t.Run(op+"/"+string(kind), func(t *testing.T) {
				t.Parallel()
				s, c, _ := controls(t, func() error {
					if kind == expect.CallbackExited {
						runtime.Goexit()
					}
					panic("PRIVATE")
				})
				result := make(chan error, 1)
				go func() {
					defer close(result)
					defer func() {
						if recover() != nil {
							result <- errors.New("panic escaped")
						}
					}()
					if op == "resize" {
						result <- s.Resize(25, 80)
					} else {
						result <- s.SendBreak(t.Context(), time.Second)
					}
				}()
				err := <-result
				fault, ok := errors.AsType[*expect.CallbackError](err)
				if !ok || fault.Kind != kind || strings.Contains(err.Error(), "PRIVATE") || s.Err() == nil {
					t.Fatalf("unsafe %s fault: %v", op, err)
				}
				done := make(chan struct{})
				go func() { _ = s.Close(); close(done) }()
				_ = s.Close()
				<-done
				if c.calls.Load() != 1 || c.closes.Load() != 1 {
					t.Fatal("control retried or transport closed repeatedly")
				}
			})
		}
	}
}

func TestBreakRequiresCurrentReply(t *testing.T) {
	for _, mode := range []string{"buffered", "queued", "expired", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, c, peer := controls(t, func() error { return nil })
				ctx := t.Context()
				body := "ask?"
				if mode == "buffered" {
					body += "expired#"
				}
				go func() { _, _ = peer.Write([]byte(body)) }()
				q := lit("question", "ask?")
				var late func() error
				q.Handler = func(ctx context.Context, s *expect.Session, _ expect.Result) (expect.Action, error) {
					switch mode {
					case "expired":
						late = func() error { return s.SendBreak(context.WithoutCancel(ctx), time.Second) }
						return expect.Return, nil
					case "cancelled":
						cancelled, cancel := context.WithCancel(ctx)
						cancel()
						return expect.Return, s.SendBreak(cancelled, time.Second)
					case "queued":
						go func() { _, _ = s.Send(ctx, "x") }()
						synctest.Wait()
						done := make(chan error, 1)
						go func() { done <- s.SendBreak(ctx, time.Second) }()
						synctest.Wait()
						_, _ = peer.Write([]byte("expired#"))
						synctest.Wait()
						_, _ = peer.Read(make([]byte, 1))
						return expect.Return, <-done
					}
					return expect.Return, s.SendBreak(ctx, time.Second)
				}
				_, err := s.Expect(ctx, []expect.Case{q}, expect.WithEmptyInput())
				if mode == "expired" {
					err = late()
				}
				want := expect.ErrPendingInput
				if mode == "cancelled" {
					want = context.Canceled
				}
				if !errors.Is(err, want) || c.calls.Load() != 0 || s.Err() != nil {
					t.Fatalf("break admitted: %v, calls %d", err, c.calls.Load())
				}
				if mode == "queued" || mode == "buffered" {
					if _, err := s.Poll(ctx, []expect.Case{lit("recovered", "expired#")}); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.SendBreak(ctx, time.Second); err != nil || c.calls.Load() != 1 {
					t.Fatal("ordinary break failed", err)
				}
			})
		})
	}
}

func TestCloseJoinsControlFault(t *testing.T) {
	t.Parallel()
	for _, resize := range []bool{false, true} {
		entered, leave := make(chan struct{}), make(chan struct{})
		s, c, _ := controls(t, func() error { close(entered); <-leave; runtime.Goexit(); return nil })
		result := make(chan error, 1)
		go func() {
			defer close(result)
			if resize {
				result <- s.Resize(24, 80)
			} else {
				result <- s.SendBreak(t.Context(), time.Second)
			}
		}()
		<-entered
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		<-s.Done()
		close(leave)
		if _, ok := errors.AsType[*expect.CallbackError](<-result); !ok {
			t.Fatal("control exit not classified")
		}
		if err := <-closed; err != nil || c.calls.Load() != 1 || c.closes.Load() != 1 {
			t.Fatal("close did not retire control exactly once", err)
		}
	}
}
