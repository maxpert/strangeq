package mqtt

import "sync"

// publishOutbox is a session's FIFO of outbound PUBLISH packets, read only by
// the session's writer. It holds at most limit packets: defaultOutboxSize of
// live traffic plus the session queue's window. The slice grows as packets
// arrive, so a large mqtt.prefetch allocates nothing until it is used.
type publishOutbox struct {
	mu     sync.Mutex
	queue  []*PublishPacket
	limit  int
	signal chan struct{} // capacity 1: work may be queued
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
