//go:build integration

package expect_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/gatework/expect"
)

// tcpSession uses real kernel buffers and independent TCP half-closes.
// Both endpoints are owned by the test and stay on loopback.
func tcpSession(t *testing.T) (*expect.Session, *net.TCPConn) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	deadline := time.Now().Add(15 * time.Second)
	if err := listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	d := net.Dialer{Deadline: deadline}
	local, err := d.DialContext(t.Context(), "tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	var s *expect.Session
	defer func() {
		if s == nil {
			_ = local.Close()
		}
	}()
	peer, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	if err := peer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	if err := local.(*net.TCPConn).SetWriteBuffer(4096); err != nil {
		t.Fatal(err)
	}
	s, err = expect.NewSession(local)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, peer
}

func TestTCP_HalfClose(t *testing.T) {
	t.Parallel()
	s, peer := tcpSession(t)
	if _, err := io.WriteString(peer, "body\r\nready#tail"); err != nil {
		t.Fatal(err)
	}
	if err := peer.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	select {
	case <-s.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	r, err := s.Poll(ctx, []expect.Case{lit("prompt", "ready#")})
	if err != nil || r.Before != "body\r\n" || r.Match != "ready#" {
		t.Fatalf("prompt: %v, %v", r, err)
	}
	r, err = s.Poll(ctx, nil)
	if !errors.Is(err, io.EOF) || r.Before != "tail" {
		t.Fatalf("tail: %v, %v", r, err)
	}
	if _, err := s.SendLine(ctx, "ack"); err != nil {
		t.Fatal(err)
	}
	var ack [4]byte
	if _, err := io.ReadFull(peer, ack[:]); err != nil || string(ack[:]) != "ack\n" {
		t.Fatalf("acknowledgement: %q, %v", ack, err)
	}
}

func TestTCP_CancelBlockedWrite(t *testing.T) {
	t.Parallel()
	s, peer := tcpSession(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const size = 4 << 20
	done := make(chan struct{})
	var n int
	var err error
	go func() {
		defer close(done)
		n, err = s.Send(ctx, strings.Repeat("x", size))
	}()
	// Only cancel once the peer has seen a prefix. The peer then stops
	// reading so the send cannot fit in the small socket buffers.
	var prefix [4096]byte
	if _, readErr := io.ReadFull(peer, prefix[:]); readErr != nil {
		t.Fatal(readErr)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("blocked TCP write survived cancellation")
	}
	we, ok := errors.AsType[*expect.WriteError](err)
	if !ok || !errors.Is(err, context.Canceled) || we.Written != n || n < len(prefix) || n >= size || s.Stats().Sent != int64(n) {
		t.Fatalf("write count=%d, stats=%d, err=%v", n, s.Stats().Sent, err)
	}
	if _, err := s.Send(t.Context(), "again"); !errors.Is(err, expect.ErrClosed) {
		t.Fatalf("second send after partial write: %v", err)
	}
}
