package redact

// A projection removes withheld matches after classifying the source.
// The visible filter receives the surviving bytes and their masking spans.
// It also catches secrets formed by joining bytes across a gap.
type projection struct {
	visible Filter
	partial bool   // a live, incomplete source line has visible bytes
	hidden  []span // ordered, disjoint ranges relative to the source's held bytes
}

func (p *projection) hide(at, n int) {
	if i := len(p.hidden) - 1; i >= 0 && p.hidden[i].end == at {
		p.hidden[i].end += n
		return
	}
	p.hidden = append(p.hidden, span{start: at, end: at + n})
}

func (p *projection) release(src *Filter, cut int, final bool) []byte {
	v := &p.visible
	v.secrets, v.rules, v.mask = src.secrets, src.rules, src.mask
	masks := merge(src.masked)
	left := masks
	at := 0
	for _, gap := range p.hidden {
		if gap.start >= cut {
			break
		}
		if at < gap.start {
			left = p.copyRun(src.held, span{start: at, end: gap.start}, left)
		}
		at = gap.end
	}
	if at < cut {
		p.copyRun(src.held, span{start: at, end: cut}, left)
	}
	p.hidden = rebase(p.hidden, cut)
	src.masked = rebase(masks, cut)
	if final && p.partial {
		v.MaskPartialEnd()
	}
	return v.release(final)
}

// copyRun transfers one visible interval and any masks that intersect it.
// A mask may span several runs, so keep it until its last byte is past.
func (p *projection) copyRun(data []byte, run span, masks []span) []span {
	v := &p.visible
	offset := len(v.held) - run.start
	v.held = append(v.held, data[run.start:run.end]...)
	for len(masks) > 0 && masks[0].start < run.end {
		m := masks[0]
		if m.end > run.start {
			v.masked = append(v.masked, span{
				start: max(m.start, run.start) + offset,
				end:   min(m.end, run.end) + offset,
			})
		}
		if m.end > run.end {
			break
		}
		masks = masks[1:]
	}
	return masks
}

func rebase(spans []span, cut int) []span {
	left := spans[:0]
	for _, s := range spans {
		if s.end > cut {
			left = append(left, span{start: max(s.start-cut, 0), end: s.end - cut})
		}
	}
	return left
}
