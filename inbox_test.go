package expect

import (
	"testing"
	"testing/synctest"
)

func TestInbox_ReadBuffers(t *testing.T) {
	t.Parallel()
	b := newInbox()
	done := t.Context().Done()
	block := b.buffer()
	for i := range block {
		block[i] = byte(i % 127)
		if !b.put(block[i:i+1], done) {
			t.Fatal("unexpected interruption")
		}
	}
	chunks, n, err := b.take()
	if err != nil || n != readSize || len(chunks) != 1 || len(chunks[0]) != readSize {
		t.Fatalf("one-byte reads produced %d chunks, %d bytes, err = %v", len(chunks), n, err)
	}
	b.recycle(chunks)
	if next := b.buffer(); &next[0] != &block[0] {
		t.Fatal("complete buffer was not reused")
	}

	// A receiver can drain the prefix while the pump uses the tail.
	b.put(block[:7], done)
	prefix, _, _ := b.take()
	b.recycle(prefix)
	next := b.buffer()
	if &next[0] == &block[0] {
		t.Fatal("partial buffer recycled while its tail was live")
	}
	b.put(block[7:], done)
	b.put(next, done)
	chunks, n, err = b.take()
	if err != nil || n != 2*readSize-7 || len(chunks) != 2 || chunks[0][0] != 7 {
		t.Fatalf("disjoint reads produced %d chunks, %d bytes, err = %v", len(chunks), n, err)
	}
	b.recycle(chunks)
	b.attach(nil)
	if b.spare != nil {
		t.Fatal("receiver left spare buffers behind")
	}
}

func TestInbox_Backpressure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := newInbox()
		done := make(chan struct{})
		for range readAhead / readSize {
			b.put(b.buffer(), done)
		}
		put := make(chan bool, 1)
		go func() { put <- b.put([]byte("next"), done) }()
		synctest.Wait()
		select {
		case <-put:
			t.Fatal("read-ahead limit did not stop the pump")
		default:
		}
		_, n, _ := b.take()
		if n != readAhead || !<-put {
			t.Fatal("draining the full queue lost input")
		}
		chunks, n, err := b.take()
		if err != nil || n != 4 || string(chunks[0]) != "next" {
			t.Fatal("unexpected input after backpressure")
		}
	})
}
