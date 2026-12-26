// Package vt reduces the output of a terminal-oriented peer to the text a
// line-oriented reader needs, so patterns written against plain text match
// what network devices print.
//
// Terminal filtering strips CSI (ESC [ ... final), OSC, DCS, SOS,
// PM and APC strings (terminated by BEL or ST), and other ESC sequences.
// It approximates the cursor movement devices use to erase a pager prompt
// or redraw a scrolled command line: backspace and CSI n D (cursor left)
// erase the characters before them on the current line. Carriage returns,
// line feeds and tabs pass through.
//
// CAN and SUB cancel a control string. A new ESC restarts an incomplete
// CSI or escape sequence, even when it arrived in an earlier chunk.
// A sequence split across chunks is removed as if it had arrived whole.
// Erasure reaches back through pending text to the previous line feed.
package vt

import "unicode/utf8"

const (
	esc = 0x1b
	bel = 0x07
	bs  = 0x08
	can = 0x18
	sub = 0x1a
)

type state uint8

const (
	ground   state = iota
	escape         // after ESC
	escInter       // ESC followed by intermediate bytes
	csi            // ESC [ parameters
	str            // OSC/DCS/SOS/PM/APC body
	strEsc         // ESC inside a string, maybe ST
)

// filter carries the parser state between chunks.
type filter struct {
	st    state
	param int  // CSI numeric parameter, saturating
	plain bool // the CSI parameters are digits only
}

func (f *filter) append(w *byteWindow, p []byte, spans *retainedSpans, start uint64) bool {
	out := sink{window: w, floor: len(w.bytes()), spans: spans}
	for i := 0; i < len(p); i++ {
		c := p[i]
		switch f.st {
		case ground:
			end := i + groundRun(p[i:])
			out.write(p[i:end], start+uint64(i))
			if end == len(p) {
				return out.rewrote
			}
			i = end
			if p[i] == esc {
				f.st = escape
			} else {
				out.erase(1)
			}
		case escape:
			f.escape(c)
		case escInter:
			if c == esc {
				f.st = escape
			} else if c < 0x20 || c > 0x2f {
				f.st = ground
			}
		case csi:
			f.csi(&out, c)
		case str, strEsc:
			f.str(c)
		}
	}
	return out.rewrote
}

// groundRun returns the bytes preceding the next escape or backspace.
func groundRun(p []byte) int {
	for i, c := range p {
		if c == esc || c == bs {
			return i
		}
	}
	return len(p)
}

func (f *filter) escape(c byte) {
	switch {
	case c == '[':
		f.st, f.param, f.plain = csi, 0, true
	case c == ']' || c == 'P' || c == 'X' || c == '^' || c == '_':
		f.st = str
	case c >= 0x20 && c <= 0x2f:
		f.st = escInter
	case c == esc:
		// ESC ESC: start over.
	default:
		f.st = ground // two-byte sequence, final byte dropped
	}
}

func (f *filter) csi(out *sink, c byte) {
	switch {
	case c == esc:
		f.st = escape
	case c >= '0' && c <= '9':
		if f.param < maxCount {
			f.param = f.param*10 + int(c-'0')
		}
	case c >= 0x20 && c <= 0x3f:
		f.plain = false // ';', '?', intermediates: not a plain count
	case c >= 0x40 && c <= 0x7e:
		if c == 'D' && f.plain {
			out.erase(min(max(f.param, 1), maxCount))
		}
		f.st = ground
	default:
		f.st = ground // malformed: drop the sequence
	}
}

// str skips a string sequence up to BEL or ST (ESC \).
func (f *filter) str(c byte) {
	switch {
	case f.st == strEsc && c == '\\':
		f.st = ground
	case c == bel || c == can || c == sub:
		f.st = ground
	case c == esc:
		f.st = strEsc
	default:
		f.st = str
	}
}

// maxCount bounds a cursor-left count.
const maxCount = 1e4

// sink is the buffer one Append writes to.
type sink struct {
	window  *byteWindow
	floor   int // visible size before Append, lowered by erasure
	rewrote bool
	spans   *retainedSpans
}

func (s *sink) write(p []byte, start uint64) {
	if len(p) == 0 {
		return
	}
	s.window.grow(len(p))
	s.window.data = append(s.window.data, p...)
	s.spans.append(start, len(p))
}

// erase removes up to n runes before the cursor on the current line.
func (s *sink) erase(n int) {
	before := s.window.bytes()
	after := before
	for ; n > 0 && len(after) > 0 && after[len(after)-1] != '\n'; n-- {
		_, size := utf8.DecodeLastRune(after)
		after = after[:len(after)-size]
	}
	s.window.data = s.window.data[:s.window.head+len(after)]
	s.spans.erase(len(before) - len(after))
	if len(after) < s.floor {
		s.floor, s.rewrote = len(after), true
	}
}
