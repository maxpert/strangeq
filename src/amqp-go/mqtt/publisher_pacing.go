package mqtt

import (
	"cmp"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/protocol"
)

// publisherPaceLiveness bounds one park: the reader then takes one packet, so
// a client that closed is noticed while its queue stays over.
const publisherPaceLiveness = time.Second

// publishPacer is a publisher's credit flow. When a queue it published to is
// over its depth mark while that queue's consumers drain, the queue worker arms
// the queue's gate here, and the session stops reading until the gate opens:
// RabbitMQ blocks a publishing connection whose queues are behind the same way,
// and the AMQP gateway parks a producer-only reader on the same gate.
type publishPacer struct {
	gate atomic.Pointer[pacedGate]
	flow atomic.Bool // set while parked
}

type pacedGate struct{ protocol.DepthGate }

// arm keeps the first gate: one that is already armed opens only once its own
// queue drains, and the next reply over the mark arms another.
func (p *publishPacer) arm(g protocol.DepthGate) {
	p.gate.CompareAndSwap(nil, &pacedGate{g})
}

// parkPublisher holds the read loop while the session's gate is closed. A
// session with subscriptions is never parked: it must keep reading the
// acknowledgments that drain its own deliveries. It returns false when the
// session ends while parked.
func (s *Server) parkPublisher(sess *clientSession) bool {
	g := sess.pacer.gate.Load()
	if g == nil {
		return true
	}
	if sess.hasSubscriptions() || !g.AtHighWaterMark() {
		sess.pacer.gate.Store(nil)
		return true
	}
	sess.pacer.flow.Store(true)
	defer sess.pacer.flow.Store(false)
	liveness := time.NewTimer(cmp.Or(s.paceLiveness, publisherPaceLiveness))
	defer liveness.Stop()
	// The gate's release wakes the park, and recheck runs only when the gate
	// names a time at which it may open with no event: nothing polls it.
	recheck := time.NewTimer(time.Hour)
	recheck.Stop()
	defer recheck.Stop()
	for {
		// Subscribe before the check, so a release between the two still wakes.
		wake, after := g.Wake()
		if !g.AtHighWaterMark() {
			sess.pacer.gate.Store(nil)
			return true
		}
		var recheckC <-chan time.Time
		if after > 0 {
			recheck.Reset(after)
			recheckC = recheck.C
		}
		select {
		case <-sess.done:
			return false
		case <-liveness.C:
			return true
		case <-wake:
		case <-recheckC:
		}
	}
}

// SetPublisherPaceLiveness replaces how long one park lasts before the reader
// takes a packet anyway. A test whose subscriber is held on purpose sets it past
// its own run, so a parked publisher stays parked. Call it before Start.
func (s *Server) SetPublisherPaceLiveness(d time.Duration) { s.paceLiveness = d }

func (c *clientSession) hasSubscriptions() bool {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	return len(c.subscriptions) != 0
}
