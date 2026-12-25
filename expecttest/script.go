// Package expecttest provides test fixtures for code built on expect: a
// scripted peer that plays a device byte for byte, and a writer that logs
// to the test. Sessions it creates do not record transcripts.
package expecttest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gatework/expect"
)

type stepKind uint8

const (
	stepSay stepKind = iota + 1
	stepHear
	stepPause
	stepHangup
	stepHearMasked
)

// Step is one move of a scripted peer.
type Step struct {
	kind stepKind
	text string
	d    time.Duration
}

// Say makes the peer send text.
func Say(text string) Step { return Step{kind: stepSay, text: text} }

// Hear makes the peer read exactly text next; anything else fails the
// test. Use it to prove what was, and was not, sent.
func Hear(text string) Step { return Step{kind: stepHear, text: text} }

// HearMasked is Hear for recorded text in which secrets were redacted:
// each expect.Mask matches whatever the session sends up to the text that
// follows it, or up to a line ending when it ends the text.
func HearMasked(text string) Step { return Step{kind: stepHearMasked, text: text} }

// Pause makes the peer wait d before its next step.
func Pause(d time.Duration) Step { return Step{kind: stepPause, d: d} }

// Hangup makes the peer close the connection.
func Hangup() Step { return Step{kind: stepHangup} }

// Peer is a running script.
type Peer struct {
	stop  <-chan struct{}
	conn  net.Conn
	steps []Step
	wg    sync.WaitGroup
	mu    sync.Mutex // guards err and at
	err   error
	at    int
	extra int64
}

// Pipe returns a Session connected to a peer that plays steps. At cleanup
// the session is closed, and the test fails if the script did not finish,
// heard something unexpected, or the session sent bytes after the last
// step. Options apply after expect.WithoutRecording.
func Pipe(tb testing.TB, steps []Step, opts ...expect.SessionOption) (*expect.Session, *Peer) {
	tb.Helper()
	local, remote := net.Pipe()
	s, err := expect.NewSession(local, append([]expect.SessionOption{expect.WithoutRecording()}, opts...)...)
	if err != nil {
		tb.Fatal(err)
	}
	p := &Peer{stop: tb.Context().Done(), conn: remote, steps: slices.Clone(steps)}
	p.wg.Go(p.play)
	tb.Cleanup(func() {
		tb.Helper()
		_ = s.Close()
		_ = remote.Close()
		p.wg.Wait()
		if err := p.Err(); err != nil {
			tb.Errorf("expecttest: %v", err)
		}
	})
	return s, p
}

// Err reports the first script failure, or that the script is unfinished.
func (p *Peer) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	if p.at < len(p.steps) {
		return fmt.Errorf("script stopped at step %d of %d", p.at+1, len(p.steps))
	}
	if p.extra > 0 {
		return fmt.Errorf("session sent %d extra bytes after the script ended", p.extra)
	}
	return nil
}

// Done reports whether every step was played.
func (p *Peer) Done() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.at == len(p.steps)
}

func (p *Peer) play() {
	for i, st := range p.steps {
		if err := p.step(st); err != nil {
			p.fail(fmt.Errorf("step %d: %w", i+1, err))
			_ = p.conn.Close() // release a sender blocked on a rejected step
			return
		}
		p.mu.Lock()
		p.at = i + 1
		p.mu.Unlock()
		if st.kind == stepHangup {
			return
		}
	}
	p.drain()
}

func (p *Peer) step(st Step) error {
	switch st.kind {
	case stepSay:
		_, err := io.WriteString(p.conn, st.text)
		return err
	case stepHear:
		return p.hear(st.text)
	case stepHearMasked:
		return p.hearMasked(st.text)
	case stepPause:
		select {
		case <-time.After(st.d):
			return nil
		case <-p.stop:
			return context.Canceled
		}
	case stepHangup:
		return p.conn.Close()
	}
	return errors.New("unknown step")
}

// hear reports where a replay diverged without logging either payload.
func (p *Peer) hear(text string) error {
	got := make([]byte, len(text))
	n, err := io.ReadFull(p.conn, got)
	if err != nil {
		return fmt.Errorf("read %d of %d bytes: %w", n, len(text), err)
	}
	for i, b := range got {
		if b != text[i] {
			return fmt.Errorf("input mismatch at byte %d", i)
		}
	}
	return nil
}

// hearMasked matches each delimiter only against bytes following its mask.
func (p *Peer) hearMasked(text string) error {
	head, rest, masked := strings.Cut(text, expect.Mask)
	if err := p.hear(head); err != nil {
		return err
	}
	for masked {
		var end string
		end, rest, masked = strings.Cut(rest, expect.Mask)
		if end == "" {
			if masked {
				continue // adjacent masks are a single wildcard
			}
			end = "\n"
		}
		if err := p.readThrough(end); err != nil {
			return fmt.Errorf("masked input missing delimiter: %w", err)
		}
	}
	return nil
}

// readThrough consumes up to the first occurrence of the nonempty end.
// A KMP prefix table handles overlapping delimiters in linear time. No
// secret is retained and no byte of the next step is read ahead.
func (p *Peer) readThrough(end string) error {
	prefix := make([]int, len(end))
	advance := func(n int, b byte) int {
		for n > 0 && end[n] != b {
			n = prefix[n-1]
		}
		if end[n] == b {
			n++
		}
		return n
	}
	for i := 1; i < len(end); i++ {
		prefix[i] = advance(prefix[i-1], end[i])
	}
	var one [1]byte
	for n := 0; n < len(end); {
		if _, err := io.ReadFull(p.conn, one[:]); err != nil {
			return err
		}
		n = advance(n, one[0])
	}
	return nil
}

// drain counts unexpected bytes without keeping the session contents.
func (p *Peer) drain() {
	buf := make([]byte, 512)
	for {
		n, err := p.conn.Read(buf)
		p.mu.Lock()
		p.extra += int64(n)
		p.mu.Unlock()
		if err != nil {
			return
		}
	}
}

func (p *Peer) fail(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err == nil {
		p.err = err
	}
}

// NewWriter returns a writer that logs each line to tb, for example as an
// Interact output or a slog handler destination.
func NewWriter(tb testing.TB) io.Writer {
	tb.Helper()
	return &logWriter{tb: tb}
}

type logWriter struct {
	tb   testing.TB
	mu   sync.Mutex // guards line
	line strings.Builder
}

func (w *logWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, c := range p {
		if c == '\n' {
			w.tb.Log(w.line.String())
			w.line.Reset()
			continue
		}
		w.line.WriteByte(c)
	}
	return len(p), nil
}
