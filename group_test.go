package expect_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

func TestGroup_ContinueAtEOF(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"match", "remove ended", "remove live", "exhausted", "timeout", "idle"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				a, pa := pipe(t)
				b, pb := pipe(t)
				g, err := expect.NewGroup(a, b)
				if err != nil {
					t.Fatal(err)
				}
				_ = pa.conn.Close()
				synctest.Wait()
				var calls int
				ended := expect.Case{Pattern: expect.Default(), Sessions: []*expect.Session{a}}
				ended.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
					calls++
					return expect.ContinueKeepTimer, nil
				}
				cases := []expect.Case{ended, lit("prompt", "#")}
				if mode == "exhausted" {
					ended.Pattern, ended.Sessions = expect.EOF(), []*expect.Session{b}
					cases = append(cases, ended)
				}
				opt := expect.WithTimeout(time.Second)
				if mode == "idle" {
					opt = expect.WithIdleTimeout(time.Second)
				}
				var got *expect.Session
				done := make(chan struct{})
				go func() {
					defer close(done)
					got, _, err = g.Expect(t.Context(), cases, opt)
				}()
				synctest.Wait()
				want, count := b, 1
				var wantErr error
				switch mode {
				case "remove ended":
					if err := g.Remove(t.Context(), a); err != nil {
						t.Fatal(err)
					}
					if _, err := a.Poll(t.Context(), nil); !errors.Is(err, io.EOF) {
						t.Fatalf("removed member: %v", err)
					}
					pb.say("#")
				case "remove live":
					if err := g.Remove(t.Context(), b); err != nil {
						t.Fatal(err)
					}
					want, wantErr = a, io.EOF
				case "exhausted":
					_ = pb.conn.Close()
					count, wantErr = 2, io.EOF
				case "timeout":
					wantErr = expect.ErrTimeout
				case "idle":
					wantErr = expect.ErrIdleTimeout
				default:
					pb.say("#")
				}
				<-done
				if got != want || !errors.Is(err, wantErr) || calls != count {
					t.Fatalf("got %v, %v, %d calls, want %v, %v, %d calls", got, err, calls, want, wantErr, count)
				}
			})
		})
	}
}

func TestGroup_CancelMembershipChangeDuringAdmission(t *testing.T) {
	t.Parallel()
	local, remote := net.Pipe()
	defer remote.Close()
	c := &notifyingConn{Conn: local, writing: make(chan struct{}, 1)}
	s, err := expect.NewSession(c, expect.WithKeepalive(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	group, err := expect.NewGroup(s)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	select {
	case <-c.writing: // leave the keepalive blocked on its write
	case <-ctx.Done():
		t.Fatal("keepalive did not start")
	}
	waitCtx, stop := context.WithCancel(ctx)
	defer stop()
	admitting := &notifyingContext{Context: waitCtx, waiting: make(chan struct{}, 1)}
	done := make(chan error, 1)
	go func() {
		_, _, err := group.Expect(admitting, []expect.Case{lit("prompt", "#")})
		done <- err
	}()
	select {
	case <-admitting.waiting:
	case <-ctx.Done():
		t.Fatal("group did not wait for the keepalive")
	}
	removeCtx, cancelRemove := context.WithTimeout(ctx, time.Millisecond)
	defer cancelRemove()
	removed := make(chan error, 1)
	go func() { removed <- group.Remove(removeCtx, s) }()
	select {
	case err := <-removed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("remove returned %v", err)
		}
	case <-ctx.Done():
		t.Fatal("remove blocked behind group admission")
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expect returned %v", err)
	}
}

func TestGroup_CancelExpectDuringAdd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, _ := pipe(t)
		b, peer := pipe(t, expect.WithKeepalive(time.Minute))
		group, err := expect.NewGroup(a)
		if err != nil {
			t.Fatal(err)
		}
		peer.hear("\n") // keepalive owns b until its answer times out
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, _, err := group.Expect(ctx, []expect.Case{lit("prompt", "#")})
			done <- err
		}()
		synctest.Wait()
		// A deadline on Add leaves the wait running and the list unchanged.
		short, stop := context.WithTimeout(t.Context(), time.Millisecond)
		defer stop()
		if err := group.Add(short, b); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Add deadline: %v", err)
		}
		added := make(chan error, 1)
		go func() { added <- group.Add(t.Context(), b) }()
		synctest.Wait()
		select {
		case err := <-added:
			t.Fatalf("Add returned during keepalive: %v", err)
		default:
		}
		start := time.Now()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || time.Since(start) != 0 {
			t.Fatalf("Expect ended in %v with %v", time.Since(start), err)
		}
		if err := <-added; err != nil {
			t.Fatalf("Add ended with the previous wait: %v", err)
		}
		// The change still applies to the next wait.
		time.Sleep(time.Second)
		peer.say("#")
		s, _, err := group.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(time.Second))
		if err != nil || s != b {
			t.Fatalf("next wait returned %v, %v", s, err)
		}
	})
}

type notifyingConn struct {
	net.Conn
	writing chan struct{}
}

func (c *notifyingConn) Write(p []byte) (int, error) {
	select {
	case c.writing <- struct{}{}:
	default:
	}
	return c.Conn.Write(p)
}

type notifyingContext struct {
	context.Context
	waiting chan struct{}
}

func (c *notifyingContext) Done() <-chan struct{} {
	select {
	case c.waiting <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func TestGroup_Expect(t *testing.T) {
	t.Parallel()
	a, pa := pipe(t, expect.WithLabel("a"))
	b, pb := pipe(t, expect.WithLabel("b"))
	g, err := expect.NewGroup(a, b)
	if err != nil {
		t.Fatal(err)
	}
	pb.say("standby#")
	s, r, err := g.Expect(t.Context(), []expect.Case{
		{Name: "active", Pattern: expect.Literal("active#"), Sessions: []*expect.Session{a}},
		{Name: "standby", Pattern: expect.Literal("standby#"), Sessions: []*expect.Session{b}},
	}, expect.WithTimeout(time.Second))
	if err != nil || s != b || r.Name != "standby" || r.CaseIndex != 1 {
		t.Fatalf("got %v %+v %v", s, r, err)
	}
	pa.say("standby#")
	if _, _, err := g.Expect(t.Context(), []expect.Case{{Name: "standby", Pattern: expect.Literal("standby#"), Sessions: []*expect.Session{b}}}, expect.WithTimeout(100*time.Millisecond)); !errors.Is(err, expect.ErrTimeout) {
		t.Fatalf("selector ignored: %v", err)
	}
}

func TestGroup_AddRemove(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, _ := pipe(t)
		b, pb := pipe(t)
		g, err := expect.NewGroup(a)
		if err != nil {
			t.Fatal(err)
		}
		type res struct {
			s   *expect.Session
			err error
		}
		done := make(chan res, 1)
		go func() {
			s, _, err := g.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(5*time.Second))
			done <- res{s, err}
		}()
		synctest.Wait()
		if err := g.Add(t.Context(), b); err != nil {
			t.Fatal(err)
		}
		if err := g.Remove(t.Context(), a); err != nil {
			t.Fatal(err)
		}
		pb.say("b#")
		got := <-done
		if got.err != nil || got.s != b {
			t.Fatalf("got %v %v", got.s, got.err)
		}
		if _, err := expect.NewGroup(a, a); err == nil {
			t.Fatal("duplicate member accepted")
		}
	})
}

func TestGroup_CloseCancelsHandler(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	g, err := expect.NewGroup(s)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, _, err := g.Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("#"), Handler: func(ctx context.Context, _ *expect.Session, _ expect.Result) (expect.Action, error) {
			close(entered)
			<-ctx.Done()
			return expect.Return, ctx.Err()
		}}})
		done <- err
	}()
	p.say("#")
	<-entered
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, expect.ErrClosed) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("handler remained blocked after Close")
	}
}

func TestGroup_HandlerPanicReleasesLeases(t *testing.T) {
	t.Parallel()
	a, p := pipe(t)
	b, q := pipe(t)
	g, err := expect.NewGroup(a, b)
	if err != nil {
		t.Fatal(err)
	}
	p.say("!")
	func() {
		defer func() {
			if recover() == nil {
				t.Error("expected handler panic")
			}
		}()
		_, _, _ = g.Expect(t.Context(), []expect.Case{{Pattern: expect.Literal("!"), Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) { panic("handler") }}})
	}()
	q.say("#")
	if member, _, err := g.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(time.Second)); err != nil || member != b {
		t.Fatalf("group reuse: %v %v", member, err)
	}
}

func TestGroup_ClosedMemberStopsMatching(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		other, q := pipe(t)
		group, err := expect.NewGroup(s, other)
		if err != nil {
			t.Fatal(err)
		}
		p.say("a!b#")
		q.say("ready#") // next in round-robin order after the stop handler
		synctest.Wait()
		stop := lit("stop", "!")
		stop.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			return expect.Continue, s.Close()
		}
		member, r, err := group.Expect(t.Context(), []expect.Case{stop, lit("prompt", "#")})
		if member != s || !errors.Is(err, expect.ErrClosed) || r.CaseIndex != -1 || r.Before != "b#" {
			t.Fatalf("closed member returned %v, %v, %v", member, r, err)
		}
		if r, err := other.Poll(t.Context(), []expect.Case{lit("prompt", "#")}); err != nil || r.Buffer() != "ready#" {
			t.Fatalf("other member returned %q, %v", r.Buffer(), err)
		}
	})
}

func TestGroup_ClosedMemberSkipsTimeoutHandler(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		other, _ := pipe(t)
		s, p := pipe(t)
		g, err := expect.NewGroup(other, s)
		if err != nil {
			t.Fatal(err)
		}
		p.say("!tail")
		synctest.Wait()
		closePeer := lit("close", "!")
		closePeer.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			time.Sleep(2 * time.Second)
			return expect.ContinueKeepTimer, s.Close()
		}
		timeout := expect.Case{Pattern: expect.Timeout()}
		timeout.Handler = func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
			t.Error("timeout handler ran after a member closed")
			return expect.Return, nil
		}
		member, r, err := g.Expect(t.Context(), []expect.Case{closePeer, timeout}, expect.WithTimeout(time.Second))
		if member != s || !errors.Is(err, expect.ErrClosed) || r.CaseIndex != -1 || r.Before != "tail" {
			t.Fatalf("closed session returned %v, %v, %v", member, r, err)
		}
	})
}

func TestGroup_ActiveMembersDuringAdd(t *testing.T) {
	t.Parallel()
	const timeout = 10 * time.Millisecond
	for _, tt := range []struct {
		name    string
		send    bool
		want    error
		elapsed time.Duration
	}{
		{name: "match", send: true},
		{name: "timeout", want: expect.ErrTimeout, elapsed: timeout},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				a, pa := pipe(t)
				b, pb := pipe(t, expect.WithKeepalive(time.Minute))
				group, err := expect.NewGroup(a)
				if err != nil {
					t.Fatal(err)
				}
				pb.hear("\n")
				start := time.Now()
				done := make(chan error, 1)
				go func() {
					_, _, err := group.Expect(t.Context(), []expect.Case{lit("prompt", "#")}, expect.WithTimeout(timeout))
					done <- err
				}()
				synctest.Wait()
				added := make(chan error, 1)
				go func() { added <- group.Add(t.Context(), b) }()
				synctest.Wait()
				if tt.send {
					pa.say("#")
				}
				err = <-done
				if elapsed := time.Since(start); !errors.Is(err, tt.want) || elapsed != tt.elapsed {
					t.Errorf("Expect returned %v after %v, want %v after %v", err, elapsed, tt.want, tt.elapsed)
				}
				if err := <-added; err != nil || time.Since(start) != tt.elapsed {
					t.Fatalf("Add returned %v after %v", err, time.Since(start))
				}
			})
		})
	}
}

func TestGroup_AddAfterKeepalive(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, _ := pipe(t)
		b, pb := pipe(t, expect.WithKeepalive(time.Minute))
		group, err := expect.NewGroup(a)
		if err != nil {
			t.Fatal(err)
		}
		pb.hear("\n")
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { _, _, err := group.Expect(ctx, []expect.Case{lit("prompt", "#")}); done <- err }()
		synctest.Wait()
		if err := group.Add(ctx, b); err != nil {
			t.Fatal(err)
		}
		pb.say("#")
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestGroup_RemoveDuringPendingAdd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, _ := pipe(t)
		b, pb := pipe(t, expect.WithKeepalive(time.Minute))
		group, err := expect.NewGroup(a)
		if err != nil {
			t.Fatal(err)
		}
		pb.hear("\n")
		type result struct {
			s   *expect.Session
			r   expect.Result
			err error
		}
		done := make(chan result, 1)
		go func() {
			s, r, err := group.Expect(t.Context(), []expect.Case{lit("prompt", "#")})
			done <- result{s: s, r: r, err: err}
		}()
		synctest.Wait()
		added := make(chan error, 2)
		for range 2 {
			go func() { added <- group.Add(t.Context(), b) }()
		}
		synctest.Wait()
		start := time.Now()
		if err := group.Remove(t.Context(), a); err != nil {
			t.Fatal(err)
		}
		got := <-done
		if !errors.Is(got.err, expect.ErrNoSessions) || got.s != nil || got.r.CaseIndex != -1 {
			t.Errorf("last member removed: %+v", got)
		}
		first, second := <-added, <-added
		if first != nil {
			first, second = second, first
		}
		if _, ok := errors.AsType[*expect.ConfigError](second); first != nil || !ok {
			t.Fatalf("concurrent Add errors = %v, %v", first, second)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("changes blocked for %v", elapsed)
		}
	})
}

func TestGroup_CloseSiblingDuringHandler(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		active, p := pipe(t)
		removed, _ := pipe(t)
		added, _ := pipe(t)
		g, err := expect.NewGroup(active, removed)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cause := errors.New("callback cleanup")
		entered := make(chan struct{})
		c := lit("callback", "#")
		c.Handler = func(ctx context.Context, _ *expect.Session, _ expect.Result) (expect.Action, error) {
			close(entered)
			<-ctx.Done()
			return expect.Return, errors.Join(ctx.Err(), cause)
		}
		done := make(chan error, 1)
		go func() {
			_, _, err := g.Expect(ctx, []expect.Case{c})
			done <- err
		}()
		synctest.Wait()
		if err := g.Add(t.Context(), added); err != nil {
			t.Fatal(err)
		}
		if err := g.Remove(t.Context(), removed); err != nil {
			t.Fatal(err)
		}
		p.say("#")
		<-entered
		if err := removed.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("removed session interrupted handler: %v", err)
		default:
		}
		if err := added.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, expect.ErrClosed) || !errors.Is(err, context.Canceled) || !errors.Is(err, cause) {
				t.Fatalf("lost callback errors after Close: %v", err)
			}
		default:
			cancel()
			<-done
			t.Fatal("handler remained blocked after sibling Close")
		}
		if _, err := active.Poll(t.Context(), nil); !errors.Is(err, expect.ErrTimeout) {
			t.Fatalf("active session still held: %v", err)
		}
	})
}
