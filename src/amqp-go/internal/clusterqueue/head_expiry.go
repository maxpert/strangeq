package clusterqueue

// HeadExpiryWatcher learns, on one replica, when each queue's head message
// expires: atMS is the head's expiry in Unix milliseconds, or 0 once the queue
// is empty, its head has no expiry, or it is gone. Each change is told once,
// after the command that made it, so a publish behind an unchanged head tells
// nothing. The machine calls it from apply; it must not block or call back.
//
// RabbitMQ expires a quorum queue's messages the same way: after each command
// rabbit_fifo's timer_effect arms the expire_msgs timer for the next message's
// expiry, and only the leader's timer fires (ExpireMessages).
type HeadExpiryWatcher interface {
	HeadExpiry(queue string, incarnation QueueID, atMS int64)
}

// WatchHeadExpiry sets this replica's watcher and tells it every queue's head.
// The caller serializes it with apply and restore.
func (m *Machine) WatchHeadExpiry(w HeadExpiryWatcher) {
	m.headExpiry = w
	for name, q := range m.state.Queues {
		q.headExpiresAtMS = 0
		m.noteHead(name, q)
	}
}

// noteHeads tells the watcher the heads a command of kind on queue may have
// changed: those of every queue for the kinds that sweep all of them, else
// queue's.
func (m *Machine) noteHeads(kind QueueCommandKind, queue string) {
	switch kind {
	case ExpireSessions, GatewayDown, DiscardTransientMessages:
		for name, q := range m.state.Queues {
			m.noteHead(name, q)
		}
	default:
		if q := m.state.Queues[queue]; q != nil {
			m.noteHead(queue, q)
		}
	}
}

// noteHead tells the watcher q's head expiry if it changed. It reads what
// expireHeadReady reads: the expiry of Ready's first message.
func (m *Machine) noteHead(name string, q *queueState) {
	var at int64
	if len(q.Ready) != 0 {
		at = q.expiration(q.Ready[0].ID)
	}
	if at != q.headExpiresAtMS {
		q.headExpiresAtMS = at
		m.headExpiry.HeadExpiry(name, q.ID, at)
	}
}

// forgetHead tells the watcher that q, which is gone, has no head.
func (m *Machine) forgetHead(name string, q *queueState) {
	if m.headExpiry != nil && q.headExpiresAtMS != 0 {
		q.headExpiresAtMS = 0
		m.headExpiry.HeadExpiry(name, q.ID, 0)
	}
}
