package mqtt

import (
	"sync"
	"sync/atomic"
)

// publishOutbox is a session's FIFO of outbound PUBLISH packets, read only by
// the session's writer. It holds at most limit packets: defaultOutboxSize of
// live traffic plus the session queue's window. The slice grows as packets
// arrive, so a large mqtt.prefetch allocates nothing until it is used.
type publishOutbox struct {
	mu     sync.Mutex
	queue  []*PublishPacket
	limit  int
	signal chan struct{} // capacity 1: work may be queued
	// control holds encoded replies (PUBACK, SUBACK, ...) that arrived while
	// the socket was held, in order; whoever holds the socket next writes
	// them before its own bytes. hasControl lets that holder skip mu.
	control    []byte
	hasControl atomic.Bool
}

func newPublishOutbox(limit int) *publishOutbox {
	return &publishOutbox{limit: limit, signal: make(chan struct{}, 1)}
}

// push queues pkt, or reports false when the outbox already holds limit.
func (o *publishOutbox) push(pkt *PublishPacket) bool {
	o.mu.Lock()
	if len(o.queue) >= o.limit {
		o.mu.Unlock()
		return false
	}
	o.queue = append(o.queue, pkt)
	o.mu.Unlock()
	select {
	case o.signal <- struct{}{}:
	default:
	}
	return true
}

// takeAll returns every queued packet in order and keeps spare, emptied, as
// the next queue, so the writer and the outbox trade two slices.
func (o *publishOutbox) takeAll(spare []*PublishPacket) []*PublishPacket {
	o.mu.Lock()
	queued := o.queue
	o.queue = spare[:0]
	o.mu.Unlock()
	return queued
}

// pushControl queues an encoded reply behind those already queued and wakes
// the writer.
func (o *publishOutbox) pushControl(raw []byte) {
	o.mu.Lock()
	o.control = append(o.control, raw...)
	o.hasControl.Store(true)
	o.mu.Unlock()
	select {
	case o.signal <- struct{}{}:
	default:
	}
}

// takeControl returns the queued replies and keeps spare, emptied, as the next
// lane. The caller holds the socket, so nothing queued later is written first.
func (o *publishOutbox) takeControl(spare []byte) []byte {
	if !o.hasControl.Load() {
		return spare
	}
	o.mu.Lock()
	queued := o.control
	o.control = spare[:0]
	o.hasControl.Store(false)
	o.mu.Unlock()
	return queued
}
