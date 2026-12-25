package redact

import "slices"

// Duplex preserves the order of two independently redacted streams.
// Each turn counts original bytes, not bytes after replacement. A later
// answer cannot overtake a prompt still waiting for its line ending.
// The owner serializes calls and uses the filters only through Duplex.
type Duplex struct {
	turns   []turn
	pending int
}

type turn struct {
	filter *Filter
	n      int
}

// Keep at most two lines of lookahead. Bound the number of turns as
// well, so alternating single bytes cannot build a large queue.
const (
	maxPending = 2 * maxLine
	maxTurns   = 256
)

// Append accepts data on one side and emits any newly decided turns on
// either side. Both filters must share the same secrets and rules.
func (d *Duplex) Append(f *Filter, data []byte, emit func(*Filter, []byte) error) error {
	if !f.Active() {
		return emit(f, f.Append(data))
	}
	for p := range slices.Chunk(data, maxLine) {
		f.retain(p)
		d.pending += len(p)
		if i := len(d.turns) - 1; i >= 0 && d.turns[i].filter == f {
			d.turns[i].n += len(p)
		} else {
			d.turns = append(d.turns, turn{f, len(p)})
		}
		if err := d.drain(false, emit); err != nil {
			return err
		}
	}
	return nil
}

// Finish releases both unterminated tails in their original order.
func (d *Duplex) Finish(emit func(*Filter, []byte) error) error {
	return d.drain(true, emit)
}

func (d *Duplex) drain(final bool, emit func(*Filter, []byte) error) error {
	for len(d.turns) > 0 {
		first := &d.turns[0]
		f := first.filter
		n := min(first.n, f.ready(final))
		if n == 0 {
			if d.pending <= maxPending && len(d.turns) <= maxTurns {
				return nil
			}
			// One side may stay silent forever. Mask the undecided
			// bytes and any continuation instead of blocking the peer.
			f.maskPending()
			n = first.n
		}
		out := f.take(n, final)
		d.pending -= n
		first.n -= n
		if first.n == 0 {
			if len(d.turns) == 1 {
				d.turns = d.turns[:0]
			} else {
				d.turns = d.turns[1:]
			}
		}
		if len(out) > 0 {
			if err := emit(f, out); err != nil {
				return err
			}
		}
	}
	return nil
}

// maskPending is used only when no byte can yet be released. A secret
// may straddle this forced boundary, just as at a receiver handoff.
func (f *Filter) maskPending() {
	n := len(f.held)
	f.masked = append(f.masked[:0], span{0, n})
	f.MaskPartialStart(f.held[n-1] != '\n')
	if len(f.rules) > 0 {
		f.lineAt, f.scanned = n, n
	}
}
