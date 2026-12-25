package expect

import "sync"

// readAhead bounds the bytes the read pump queues ahead of the receiver.
const readAhead = 256 << 10

// inbox hands input from the read pump to the current receiver. The pump
// blocks while readAhead bytes are queued, which bounds memory without
// dropping data.
type inbox struct {
	mu     sync.Mutex // guards the fields below
	chunks [][]byte
	spare  [][]byte // complete read buffers available to this session only
	size   int
	err    error         // terminal read error until taken
	wake   chan struct{} // receiver signal (cap 1), nil without receiver
	room   chan struct{} // pump signal (cap 1)
}

func newInbox() *inbox { return &inbox{room: make(chan struct{}, 1)} }

// buffer gives the pump exclusive use of a read buffer.
func (b *inbox) buffer() []byte {
	b.mu.Lock()
	if i := len(b.spare) - 1; i >= 0 {
		p := b.spare[i]
		b.spare[i] = nil
		b.spare = b.spare[:i]
		b.mu.Unlock()
		return p
	}
	b.mu.Unlock()
	return make([]byte, readSize)
}

// recycle returns only complete buffers after the receiver has copied
// their bytes. A partial buffer may still have a live tail in the pump.
func (b *inbox) recycle(chunks [][]byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, p := range chunks {
		if len(b.spare) == readAhead/readSize {
			return
		}
		if len(p) == readSize && cap(p) == readSize {
			b.spare = append(b.spare, p)
		}
	}
}

// put queues a nonempty slice, waiting for room until done closes. The
// pump can continue reading into the unused tail, never into p itself.
func (b *inbox) put(p []byte, done <-chan struct{}) bool {
	for {
		b.mu.Lock()
		if b.size < readAhead {
			b.appendChunk(p)
			b.size += len(p)
			b.signal()
			b.mu.Unlock()
			return true
		}
		b.mu.Unlock()
		select {
		case <-b.room:
		case <-done:
			return false
		}
	}
}

// appendChunk coalesces adjacent reads from the same backing array. A
// byte-at-a-time peer then costs one slice header per buffer, not per byte.
// The caller holds mu.
func (b *inbox) appendChunk(p []byte) {
	if i := len(b.chunks) - 1; i >= 0 {
		last := b.chunks[i]
		tail := last[len(last):cap(last)]
		if len(tail) >= len(p) && &tail[0] == &p[0] {
			b.chunks[i] = last[:len(last)+len(p)]
			return
		}
	}
	b.chunks = append(b.chunks, p)
}

// ready checks the queue itself. A wake signal can outlive the input it
// announced if a receiver pulled the input before reading the signal.
func (b *inbox) ready() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.chunks) > 0 || b.err != nil
}

// take transfers both data and the terminal error to the receiver.
// Session.rxErr retains the error for later receivers. Leaving it queued
// would make every idle deadline look like a fresh wakeup.
func (b *inbox) take() ([][]byte, int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	chunks, size, err := b.chunks, b.size, b.err
	b.chunks, b.size, b.err = nil, 0, nil
	if len(chunks) > 0 {
		select {
		case b.room <- struct{}{}:
		default:
		}
	}
	return chunks, size, err
}

// attach directs wake-ups to w (nil detaches) and wakes w at once when
// input is already waiting.
func (b *inbox) attach(w chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.wake = w
	if w == nil {
		b.spare = nil // idle sessions do not hold a receiver's scratch space
	}
	if len(b.chunks) > 0 || b.err != nil {
		b.signal()
	}
}

// signal wakes the receiver; b.mu is held.
func (b *inbox) signal() {
	if b.wake == nil {
		return
	}
	select {
	case b.wake <- struct{}{}:
	default:
	}
}
