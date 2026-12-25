package expect

import (
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"sync"
	"time"
)

// relayFlush is how long a route holds a possible partial match while its
// source is silent before forwarding it anyway.
const relayFlush = 50 * time.Millisecond

// Route forwards the output of one Source to its Targets (raw bytes,
// through their serialized Send) and to Output (redacted), for example to
// bridge a console line to another session or tee a device to a log.
// Bytes matched by Cases are withheld unless ForwardMatches is set. Each
// source belongs to one route. Sessions and outputs are borrowed. Routes
// in the same Relay may share an Output. Writes to it are serialized.
// FullBuffer, EOF and Default at EOF receive the pending tail in
// Result.Before. The route forwards that tail before calling the handler,
// regardless of ForwardMatches.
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
// a failing target is reported as a *RouteError, even if a sibling route
// has already returned. A handler panic or Goexit ends the routes with
// a *CallbackError. The relative timer defaults to NoTimeout.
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
	serializeOutputs(rs)
	start := time.Now()
	err := runRoutes(ctx, rs)
	if err == nil {
		// Every route has stopped. Flush only bytes already forwarded to
		// its redaction filter, including tails held by sibling routes.
		for _, r := range rs {
			err = errors.Join(err, r.finishOutput())
		}
	}
	for _, r := range rs {
		err = r.m.s.complete(ctx, Event{Op: OpRelay, Duration: time.Since(start)}, err)
	}
	return err
}

// serializeOutputs leaves distinct writers independent. Writers with
// non-comparable values share one lock because they cannot be map keys.
func serializeOutputs(routes []*relayRoute) {
	if len(routes) < 2 {
		return
	}
	locks := make(map[io.Writer]*sync.Mutex)
	for _, r := range routes {
		key := r.rt.Output
		if key == nil {
			continue
		}
		if !reflect.ValueOf(key).Comparable() {
			key = nil
		}
		if locks[key] == nil {
			locks[key] = &sync.Mutex{}
		}
		r.rt.Output = lockedOutput{mu: locks[key], dst: r.rt.Output}
	}
}

type lockedOutput struct {
	mu  *sync.Mutex
	dst io.Writer
}

func (w lockedOutput) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.dst.Write(p)
}

// runRoutes cancels siblings on the first exit but joins every result.
// An interrupted write may have reached a target even if another route
// finished successfully, so returning only the first error loses data.
func runRoutes(ctx context.Context, routes []*relayRoute) error {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make([]error, len(routes))
	var wg sync.WaitGroup
	for i, r := range routes {
		wg.Go(func() {
			defer cancel()
			normal := false
			defer func() {
				if recover() != nil {
					errs[i] = &CallbackError{Kind: CallbackPanicked}
				} else if !normal {
					errs[i] = &CallbackError{Kind: CallbackExited}
				}
			}()
			err := r.run(run)
			normal = true
			// Ignore only plain sibling cancellation. Wrapped errors may
			// carry an admitted byte count or an independent close error.
			if err != run.Err() { //nolint:errorlint // preserve wrapped cancellation and partial writes
				errs[i] = err
			}
		})
	}
	wg.Wait()
	return errors.Join(append(errs, ctx.Err())...)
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
	if rt.Output != nil && isNil(rt.Output) {
		return nil, configError("relay route", "nil output")
	}
	if rt.Source == nil || slices.Contains(rt.Targets, nil) {
		return nil, configError("relay route", "nil session")
	}
	if slices.ContainsFunc(earlier, func(e Route) bool { return e.Source == rt.Source }) {
		return nil, configError("relay route", "source in two routes")
	}
	o, err := rt.Source.prepare(rt.Cases, opts)
	if err != nil {
		return nil, err
	}
	if !o.timeoutSet {
		o.timeout = NoTimeout
	}
	l, err := rt.Source.acquireInput(ctx, nil, true)
	if err != nil {
		return nil, err
	}
	m := newStreamMember(l, rt.Cases, o, true)
	return &relayRoute{index: i, rt: rt, l: l, m: m, o: o, filter: l.outputFilter()}, nil
}

func (r *relayRoute) run(ctx context.Context) error {
	s := r.m.s
	ctx, cancel := s.scoped(ctx)
	defer cancel()
	w := newWaiter(r.o, r.l.wake, r.m)
	defer w.timer.stop()
	defer w.idle.stop()
	flush := time.NewTimer(relayFlush)
	defer flush.Stop()
	var flushNow bool
	for {
		if err := ctx.Err(); err != nil {
			return s.closedErr(err)
		}
		if r.l.pull() {
			flushNow = false
			flush.Reset(relayFlush)
			w.idle.reset()
		}
		if done, err := r.step(ctx, w, flushNow); done || err != nil {
			return s.closedErr(err)
		}
		flushNow = false
		select {
		case <-ctx.Done():
			return s.closedErr(ctx.Err())
		case <-r.l.wake:
		case <-flush.C:
			// Input queued during a handler takes priority over flushing.
			flushNow = true
		case <-w.timer.c():
			if out := w.timeout(ctx); !w.continueAfter(&out) {
				return s.closedErr(out.err)
			}
		case <-w.idle.c():
			if out := w.idleTimeout(ctx); out.err != nil {
				return out.err
			}
		}
	}
}

// step runs cases over pending input and forwards what can no longer be
// part of a match; flush forwards everything.
func (r *relayRoute) step(ctx context.Context, w *waiter, flush bool) (bool, error) {
	s := r.m.s
	if done, err := w.scanForwarded(ctx, &r.routed, r.forwardMatch); done {
		return true, err
	}
	ended := r.l.ended()
	cut := len(s.rx)
	if !flush && !ended {
		cut = r.m.hold(r.o.window)
	}
	if err := r.forwardTo(ctx, cut); err != nil {
		return true, err
	}
	if cut > 0 {
		r.m.trim(cut)
		r.routed -= cut
	}
	if r.l.overLimit() {
		return true, ErrBufferLimit
	}
	if !ended {
		return false, nil
	}
	if cleanEOF(s.rxErr) {
		return true, nil
	}
	return true, errors.Join(s.closedErr(s.rxErr), r.finishOutput())
}

// forwardMatch forwards the prefix, giving the output filter the context
// of any omitted match. A withheld newline may release a buffered line.
func (r *relayRoute) forwardMatch(ctx context.Context, start, end int) error {
	if r.rt.ForwardMatches {
		return r.forwardTo(ctx, end)
	}
	if err := r.forwardTo(ctx, start); err != nil {
		return err
	}
	if end <= r.routed {
		return nil
	}
	skipped := r.m.s.rx[r.routed:end]
	r.routed = end
	if r.rt.Output == nil {
		return nil
	}
	return writeOutput(r.rt.Output, r.filter.Skip(skipped))
}

func (r *relayRoute) finishOutput() error {
	if r.rt.Output == nil {
		return nil
	}
	return writeOutput(r.rt.Output, r.filter.Finish(r.m.s.rx[r.routed:], r.l.ended()))
}

func (r *relayRoute) forwardTo(ctx context.Context, end int) error {
	if end <= r.routed {
		return nil
	}
	p := r.m.s.rx[r.routed:end]
	if r.rt.Output != nil {
		if err := writeOutput(r.rt.Output, r.filter.Append(p)); err != nil {
			return err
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
