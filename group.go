package expect

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Group waits on several sessions at once, for example the two members of
// an HA pair or a fleet of console lines. Members are borrowed: the Group
// never closes them. Only one Expect runs on a Group at a time; Add and
// Remove may be called while it runs, but not from its handlers.
type Group struct {
	mu      sync.Mutex // guards members and run
	members []*Session
	run     *groupRun // the running Expect, or nil
}

// groupRun lets Add and Remove reach a running Expect.
type groupRun struct {
	ctl  chan waitControl
	done chan struct{}
}

// NewGroup returns a group of distinct, non-nil sessions. It performs no
// I/O.
func NewGroup(sessions ...*Session) (*Group, error) {
	g := &Group{}
	for _, s := range sessions {
		if err := g.check(s); err != nil {
			return nil, err
		}
		g.members = append(g.members, s)
	}
	return g, nil
}

// Expect waits until a case returns on any member and reports which
// member matched. Case.Sessions binds a case to some members. Members are
// served round-robin so a chatty member cannot starve the others. A
// member's own Before and After rules apply to it. The relative timer
// defaults to the first member's default timeout. Closing any current
// member cancels a running handler's context.
func (g *Group) Expect(ctx context.Context, cases []Case, opts ...MatchOption) (*Session, Result, error) {
	g.mu.Lock()
	if g.run != nil {
		g.mu.Unlock()
		return nil, failed("", nil), ErrBusy
	}
	if len(g.members) == 0 {
		g.mu.Unlock()
		return nil, failed("", nil), ErrNoSessions
	}
	sessions := slices.Clone(g.members)
	run := &groupRun{ctl: make(chan waitControl), done: make(chan struct{})}
	g.run = run
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.run = nil
		close(run.done)
		g.mu.Unlock()
	}()

	o, err := sessions[0].prepare(cases, opts)
	if err != nil {
		return nil, failed("", nil), err
	}
	wake := make(chan struct{}, 1)
	members, err := g.acquireMembers(ctx, sessions, wake, cases, o)
	if err != nil {
		return nil, failed("", nil), err
	}
	w := newWaiter(o, wake, members...)
	w.control, w.cases = run.ctl, cases
	defer func() {
		for _, m := range w.members {
			m.l.release()
		}
	}()
	start := time.Now()
	m, r, err := w.wait(ctx)
	if m == nil {
		return nil, r, err
	}
	if err != nil {
		m.waitFailed(ctx, OpExpect, o, err)
	}
	m.s.emitWait(ctx, OpExpect, r, start, err)
	return m.s, r, err
}

// Add makes s a member. During Expect, Add waits for an active keepalive
// without delaying the other members. Another receiver on s returns ErrBusy.
func (g *Group) Add(ctx context.Context, s *Session) error {
	g.mu.Lock()
	err := g.check(s)
	g.mu.Unlock()
	if err != nil {
		return err
	}
	return g.change(ctx, s, g.add)
}

// Remove drops s from the group. During Expect, its input is released with
// any unconsumed bytes kept for the next receiver.
func (g *Group) Remove(ctx context.Context, s *Session) error {
	return g.change(ctx, s, g.remove)
}

// invoke watches the current members only while the handler is running.
// During Expect only the waiter changes membership, between callbacks.
// No group lock is held across user code.
func (g *Group) invoke(ctx context.Context, h Handler, s *Session, r Result) (Action, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, member := range g.members {
		stop := member.onClose(cancel)
		defer stop()
	}
	act, err := h(ctx, s, r)
	if err != nil {
		for _, member := range g.members {
			if member.closed.Load() {
				return act, member.closedErr(err)
			}
		}
	}
	return act, err
}

// change updates both member lists together. Only the waiter can edit its
// live list, so it reports a pending keepalive to the caller for retry.
func (g *Group) change(ctx context.Context, s *Session, apply func(*Session, *waiter) admission) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		g.mu.Lock()
		run := g.run
		if run == nil {
			defer g.mu.Unlock()
			return apply(s, nil).err
		}
		g.mu.Unlock()

		reply := make(chan admission, 1)
		select {
		case run.ctl <- func(_ context.Context, w *waiter) {
			if err := ctx.Err(); err != nil {
				reply <- admission{err: err}
				return
			}
			g.mu.Lock()
			result := apply(s, w)
			g.mu.Unlock()
			reply <- result
		}:
			// Once accepted, wait for a definitive answer even if ctx ends.
		case <-run.done:
			continue
		case <-ctx.Done():
			return ctx.Err()
		}

		result := <-reply
		if result.retry == nil {
			return result.err
		}
		select {
		case <-result.retry:
		case <-run.done: // retry against the next wait or just the member list
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return ErrClosed
		}
	}
}

// add and remove run with g.mu held. A nil waiter means the group is idle.
func (g *Group) add(s *Session, w *waiter) admission {
	if err := g.check(s); err != nil {
		return admission{err: err}
	}
	if w != nil {
		l := &lease{s: s, wake: w.wake}
		if a := l.tryClaim(); a.retry != nil || a.err != nil {
			return a
		}
		m := newMember(l, w.cases, w.o)
		m.group = g
		w.members = append(w.members, m)
	}
	g.members = append(g.members, s)
	return admission{}
}

func (g *Group) remove(s *Session, w *waiter) admission {
	i := slices.Index(g.members, s)
	if i < 0 {
		return admission{}
	}
	if w != nil {
		w.members[i].l.release()
		w.members = slices.Delete(w.members, i, i+1)
		if i < w.next {
			w.next--
		}
	}
	g.members = slices.Delete(g.members, i, i+1)
	return admission{}
}

// check rejects nil and duplicate members; g.mu is held.
func (g *Group) check(s *Session) error {
	if s == nil {
		return configError("group member", "nil")
	}
	if slices.Contains(g.members, s) {
		return configError("group member", "duplicate")
	}
	return nil
}

// acquireMembers takes the input of every member, or of none.
func (g *Group) acquireMembers(ctx context.Context, sessions []*Session, wake chan struct{}, cases []Case, o matchOptions) ([]*member, error) {
	members := make([]*member, 0, len(sessions))
	for i, s := range sessions {
		l := &lease{s: s, wake: wake}
		if err := l.acquire(ctx, nil, sessions[:i]...); err != nil {
			for _, m := range members {
				m.l.release()
			}
			return nil, err
		}
		m := newMember(l, cases, o)
		m.group = g
		members = append(members, m)
	}
	return members, nil
}
