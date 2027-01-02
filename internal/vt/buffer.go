package vt

import "slices"

// Buffer holds the pending input and, when enabled, its terminal text.
// Both views advance together. The zero value stores only raw input.
type Buffer struct {
	raw, text byteWindow
	filter    filter
	spans     retainedSpans
	wireStart uint64
	terminal  bool
	split     bool // raw and visible bytes need separate storage
}

// NewBuffer returns an empty buffer with optional terminal filtering.
func NewBuffer(terminal bool) Buffer { return Buffer{terminal: terminal} }

// Bytes returns the requested view until the next change to the buffer.
func (b *Buffer) Bytes(raw bool) []byte {
	if b.split && !raw {
		return b.text.bytes()
	}
	return b.raw.bytes()
}

// Len returns the number of pending raw bytes.
func (b *Buffer) Len() int { return len(b.raw.bytes()) }

// Grow reserves space for n additional raw bytes.
func (b *Buffer) Grow(n int) { b.raw.grow(n) }

// Append adds p to the raw input and returns the length of the previous
// text prefix left untouched, even if erased bytes were drawn again.
func (b *Buffer) Append(p []byte) int {
	n := b.Len()
	b.raw.grow(len(p))
	b.raw.data = append(b.raw.data, p...)
	if !b.terminal {
		return n
	}
	// Plain CLI output needs neither a second copy nor an offset map.
	// A later erase can still reach into the unconsumed prefix.
	if !b.split {
		if groundRun(p) == len(p) {
			return n
		}
		b.split = true
		prefix := b.raw.bytes()[:n]
		// Reserve for both the prefix and the first edited chunk. A
		// colored prompt after a large plain body would otherwise copy
		// the entire prefix twice.
		if len(prefix) > 0 {
			reserve := b.Len()
			if len(prefix) <= shrinkCap {
				// Invisible controls alone should not evict a reusable window.
				reserve = min(reserve, shrinkCap)
			}
			b.text.grow(reserve)
		}
		out := sink{window: &b.text, spans: &b.spans}
		out.write(prefix, b.wireStart)
	}
	return b.filter.append(&b.text, p, &b.spans, b.wireStart+uint64(n))
}

// SourceLen returns how many raw bytes a prefix in the given view spans.
func (b *Buffer) SourceLen(n int, raw bool) int {
	if n > 0 && b.split && !raw {
		return int(b.spans.through(n) - b.wireStart)
	}
	return n
}

// Consume advances by n bytes in the selected view and returns the last
// raw byte consumed. A text match advances through its last source byte.
func (b *Buffer) Consume(n int, raw bool) byte {
	n = b.SourceLen(n, raw)
	last := b.raw.bytes()[n-1]
	b.raw.consume(n)
	if b.split {
		b.wireStart += uint64(n)
		b.text.consume(b.spans.dropBefore(b.wireStart))
		// A raw receiver may leave the parser halfway through an escape.
		if b.Len() == 0 && b.filter.st == ground {
			b.split = false
		}
	}
	return last
}

// byteWindow advances a cursor on consume and compacts when appending.
// Repeated short consumes do not move the surviving bytes.
type byteWindow struct {
	data []byte
	head int
}

const shrinkCap = 1 << 20

func (w *byteWindow) bytes() []byte { return w.data[w.head:] }

func (w *byteWindow) grow(n int) {
	if n <= cap(w.data)-len(w.data) {
		return
	}
	left := w.bytes()
	if w.head >= len(left) && n <= cap(w.data)-len(left) {
		w.data = w.data[:copy(w.data, left)]
	} else {
		// Don't cross the retention threshold just because we doubled
		// capacity. The rest of a split prompt may need only a few bytes.
		need := len(left) + n
		size := max(need, 2*cap(w.data))
		if cap(w.data) < shrinkCap && need <= shrinkCap {
			size = min(size, shrinkCap)
		}
		w.data = append(make([]byte, 0, size), left...)
	}
	w.head = 0
}

func (w *byteWindow) consume(n int) {
	if n == 0 {
		return
	}
	w.head += n
	left := w.bytes()
	if cap(w.data) > shrinkCap && len(left) < cap(w.data)/4 {
		*w = byteWindow{data: slices.Clone(left)}
	} else if len(left) == 0 {
		w.data, w.head = w.data[:0], 0
	}
}

// retainedSpans maps terminal bytes to their raw offsets. A span covers
// a contiguous run of visible bytes. Escapes and edits leave gaps.
type retainedSpans struct {
	v    []wireSpan
	head int
}

type wireSpan struct {
	start, end uint64
}

func (s *retainedSpans) append(start uint64, n int) {
	end := start + uint64(n)
	if len(s.v) > s.head && s.v[len(s.v)-1].end == start {
		s.v[len(s.v)-1].end = end
		return
	}
	if len(s.v) == cap(s.v) {
		left := s.v[s.head:]
		if s.head >= len(left) {
			s.v = s.v[:copy(s.v, left)]
		} else {
			s.v = append(make([]wireSpan, 0, 2*cap(s.v)), left...)
		}
		s.head = 0
	}
	s.v = append(s.v, wireSpan{start, end})
}

func (s *retainedSpans) erase(n int) {
	for n > 0 {
		last := &s.v[len(s.v)-1]
		width := int(last.end - last.start)
		if n < width {
			last.end -= uint64(n)
			break
		}
		n -= width
		s.v = s.v[:len(s.v)-1]
	}
	s.resetEmpty()
}

func (s *retainedSpans) through(n int) uint64 {
	for _, span := range s.v[s.head:] {
		width := int(span.end - span.start)
		if n <= width {
			return span.start + uint64(n)
		}
		n -= width
	}
	panic("vt: consumed beyond terminal text")
}

func (s *retainedSpans) dropBefore(end uint64) int {
	n := 0
	for s.head < len(s.v) {
		span := &s.v[s.head]
		if span.start >= end {
			break
		}
		n += int(min(span.end, end) - span.start)
		if span.end > end {
			span.start = end
			break
		}
		s.head++
	}
	s.resetEmpty()
	return n
}

func (s *retainedSpans) resetEmpty() {
	left := s.v[s.head:]
	if cap(s.v) > 1<<16 && len(left) < cap(s.v)/4 {
		*s = retainedSpans{v: slices.Clone(left)}
	} else if len(left) == 0 {
		s.v, s.head = s.v[:0], 0
	}
}
