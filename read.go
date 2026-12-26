package expect

import (
	"errors"
	"io"
)

const (
	readSize      = 32 << 10
	maxEmptyReads = 100
)

// readChunk accepts transient empty reads without spinning indefinitely
// or exposing an invalid slice bound to either input pump.
func readChunk(r io.Reader, buf []byte) (int, error) {
	for range maxEmptyReads {
		n, err := r.Read(buf)
		if n < 0 || n > len(buf) {
			return 0, errors.Join(errors.New("expect: invalid read count"), err)
		}
		if n != 0 || err != nil {
			return n, err
		}
	}
	return 0, io.ErrNoProgress
}

// readLoop is the only reader of the transport. It exits on a read error
// or when the session closes.
func (s *Session) readLoop() {
	defer close(s.pumpDone)
	returned := false
	defer func() {
		if !returned {
			err := transportFault(recover())
			s.startClose(err)
			s.endInput(err)
		}
	}()
	s.pumpInput()
	returned = true
}

func (s *Session) pumpInput() {
	var buf []byte
	for {
		if len(buf) == 0 {
			buf = s.in.buffer()
		}
		n, err := readChunk(s.t, buf)
		if err != nil && err != io.EOF { //nolint:errorlint // only bare EOF has no private transport details
			err = streamFailure("read transport", err)
		}
		if n > 0 || err != nil && s.dec != nil {
			var p []byte
			p, err = s.decodeInput(buf[:n], err)
			if s.dec == nil {
				// The inbox owns this prefix. Normalization may have
				// shortened it. A decoder supplies its own storage.
				buf = buf[len(p):]
			}
			if !s.receive(p) {
				return
			}
		}
		if err != nil {
			if s.interrupting.Load() {
				// Closing the transport to cancel a write also wakes Read.
				// Let the writer publish its count and cause first.
				<-s.done
			}
			if s.closed.Load() {
				err = errors.Join(ErrClosed, err)
			}
			s.endInput(err)
			return
		}
	}
}

// endInput publishes the read failure and Done together. A Poll started
// after Done must see the terminal error on its first snapshot.
func (s *Session) endInput(err error) {
	b := s.in
	b.mu.Lock()
	defer b.mu.Unlock()
	b.err = err
	s.end(err)
	b.signal()
}

// receive publishes normalized input to the tap and the receiver.
func (s *Session) receive(p []byte) bool {
	if err := s.copyToTap(s.rxFilter, p); err != nil {
		s.endInput(err)
		s.startClose(err)
		return false
	}
	s.noteReceived(len(p))
	if len(p) > 0 && !s.in.put(p, s.done) {
		s.endInput(ErrClosed)
		return false
	}
	return true
}

// decodeInput normalizes a read in place and optionally decodes it into
// separate storage. A decoder error replaces a clean EOF and preserves
// an independent read failure.
func (s *Session) decodeInput(p []byte, readErr error) ([]byte, error) {
	p = s.normalize(p)
	if s.dec == nil {
		return p, readErr
	}
	decoded, err := s.dec.decode(p, readErr != nil)
	if err == nil {
		return decoded, readErr
	}
	if readErr != nil && !cleanEOF(readErr) {
		err = errors.Join(err, readErr)
	}
	return decoded, err
}

// normalize applies the input filters in the read pump's scratch buffer.
func (s *Session) normalize(p []byte) []byte {
	if !s.o.stripParity && !s.o.removeNulls {
		return p
	}
	out := p[:0]
	for _, c := range p {
		if s.o.stripParity {
			c &= 0x7f
		}
		if c == 0 && s.o.removeNulls {
			continue
		}
		out = append(out, c)
	}
	return out
}
