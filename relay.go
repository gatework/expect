package expect

import (
	"context"
	"errors"
	"io"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"
)

// relayFlush is how long a route holds a possible partial match while its
// source is silent before forwarding it anyway.
const relayFlush = 50 * time.Millisecond

// errRelayDone ends every route when one returns.
var errRelayDone = errors.New("expect: relay done")

// Route forwards the output of one Source to its Targets (raw bytes,
// through their serialized Send) and to Output (redacted), for example to
// bridge a console line to another session or tee a device to a log.
// Bytes matched by Cases are withheld unless ForwardMatches is set. Each
// source belongs to one route; sessions are borrowed.
type Route struct {
	Source         *Session
	Targets        []*Session
	Output         io.Writer
	Cases          []Case
	ForwardMatches bool
}

// Relay runs routes until a case returns or a source reaches EOF, which
// ends all routes after forwarding what they hold, or until an error,
// which cancels all routes. Writes already admitted are never replayed;
// a failing target is reported as a *RouteError. The relative timer
// defaults to NoTimeout.
func Relay(ctx context.Context, routes []Route, opts ...MatchOption) error {
	if len(routes) == 0 {
		return configError("relay", "no routes")
	}
	rs := make([]*relayRoute, 0, len(routes))
	defer func() {
		for _, r := range rs {
			r.l.release()
		}
	}()
	for i, rt := range routes {
		r, err := newRelayRoute(ctx, i, rt, routes[:i], opts)
		if err != nil {
			return err
		}
		rs = append(rs, r)
	}
	start := time.Now()
	g, gctx := errgroup.WithContext(ctx)
	for _, r := range rs {
		g.Go(func() error { return r.run(gctx) })
	}
	err := g.Wait()
	if errors.Is(err, errRelayDone) {
		// Every route has stopped. Flush only bytes already forwarded to
		// its redaction filter, including tails held by sibling routes.
		err = nil
		for _, r := range rs {
			err = errors.Join(err, r.finishOutput())
		}
	}
	for _, r := range rs {
		r.m.s.emit(ctx, Event{Op: OpRelay, Duration: time.Since(start), Err: classify(err)})
	}
	return err
}

// relayRoute is one route's state, owned by its goroutine.
type relayRoute struct {
	index  int
	rt     Route
	l      *lease
	m      *member
	o      matchOptions
	filter *outputFilter
	routed int // prefix of pending input already forwarded or withheld
}

func newRelayRoute(ctx context.Context, i int, rt Route, earlier []Route, opts []MatchOption) (*relayRoute, error) {
	if rt.Source == nil || slices.Contains(rt.Targets, nil) {
		return nil, configError("relay route", "nil session")
	}
	if slices.ContainsFunc(earlier, func(e Route) bool { return e.Source == rt.Source }) {
		return nil, configError("relay route", "source in two routes")
	}
	o, err := rt.Source.prepare(rt.Cases, append([]MatchOption{WithTimeout(NoTimeout)}, opts...))
	if err != nil {
		return nil, err
	}
	l, err := rt.Source.acquire(ctx, nil)
	if err != nil {
		return nil, err
	}
	l.raw = true
	s := rt.Source
	filter := s.newOutputFilter()
	return &relayRoute{index: i, rt: rt, l: l, m: newMember(l, rt.Cases, o), o: o, filter: filter}, nil
}

func (r *relayRoute) run(ctx context.Context) error {
	w := newWaiter(r.o, r.l.wake, r.m)
	defer w.timer.stop()
	flush := time.NewTimer(relayFlush)
	defer flush.Stop()
	for {
		r.m.refreshRules()
		if r.l.pull() {
			flush.Reset(relayFlush)
		}
		if done, err := r.step(ctx, w, false); done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return r.m.s.closedErr(ctx.Err())
		case <-r.l.wake:
		case <-flush.C:
			if _, err := r.step(ctx, w, true); err != nil {
				return err
			}
		case <-w.timer.c():
			if out := w.timeout(ctx); out.err != nil || out.act == Return {
				return cmpOr(out.err, errRelayDone)
			}
		}
	}
}

// step runs cases over pending input and forwards what can no longer be
// part of a match; flush forwards everything.
func (r *relayRoute) step(ctx context.Context, w *waiter, flush bool) (bool, error) {
	s := r.m.s
	for {
		e, mt, ok := r.m.scanText(r.o)
		if !ok {
			break
		}
		end := mt.Start
		if r.rt.ForwardMatches {
			end = mt.End
		}
		if err := r.forwardTo(ctx, end); err != nil {
			return true, err
		}
		r.routed = max(r.routed, mt.End)
		out := r.m.fire(ctx, e, mt)
		if out.err != nil || out.act == Return {
			return true, cmpOr(out.err, errRelayDone)
		}
		if !e.c.NoConsume {
			r.routed -= mt.End
		}
		if out.act == Continue {
			w.timer.reset()
		}
	}
	ended := r.l.ended()
	cut := len(s.rx)
	if !flush && !ended {
		cut = r.m.hold()
	}
	if err := r.forwardTo(ctx, cut); err != nil {
		return true, err
	}
	if cut > 0 {
		r.l.consume(cut)
		r.m.reset()
		r.routed -= cut
	}
	if !ended {
		return false, nil
	}
	if cleanEOF(s.rxErr) {
		return true, errRelayDone
	}
	return true, errors.Join(s.closedErr(s.rxErr), r.finishOutput())
}

func (r *relayRoute) finishOutput() error {
	if r.rt.Output != nil {
		if tail := r.filter.Finish(); len(tail) > 0 {
			_, err := r.rt.Output.Write(tail)
			return err
		}
	}
	return nil
}

func (r *relayRoute) forwardTo(ctx context.Context, end int) error {
	if end <= r.routed {
		return nil
	}
	p := r.m.s.rx[r.routed:end]
	if r.rt.Output != nil {
		if visible := r.filter.Append(p); len(visible) > 0 {
			if _, err := r.rt.Output.Write(visible); err != nil {
				return err
			}
		}
	}
	for j, t := range r.rt.Targets {
		if n, err := t.Send(ctx, string(p)); err != nil {
			return &RouteError{Route: r.index, Target: j, Written: n, Cause: err}
		}
	}
	r.routed = end
	return nil
}

func cmpOr(err, fallback error) error {
	if err != nil {
		return err
	}
	return fallback
}
