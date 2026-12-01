package server

import (
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"go.uber.org/zap"
)

// consumerInfo holds cached references for a consumer, resolved from the
// broker-internal consumer identity that every Delivery carries.
type consumerInfo struct {
	channel *protocol.Channel
	// tag is the CLIENT-VISIBLE consumer tag to stamp on basic.deliver frames
	// for this consumer. It is cached here, on the identity-keyed routing
	// entry, rather than carried on every Delivery: Delivery already carries
	// the identity it is routed by, so keeping the wire tag here costs one
	// string per consumer instead of one per message, and the per-delivery
	// struct is unchanged in size.
	tag string
}

// deliveryFenceMark is the fan-in marker fenceDeliveries sends. The delivery
// loop is single-threaded and reaches the mark only after it has written
// every delivery it took from the fan-in before it.
var deliveryFenceMark = &protocol.Delivery{}

// drainMarkMessage is the message of every drain mark drainConsumerDeliveries
// sends; no delivery carries it.
var drainMarkMessage = &protocol.Message{}

// isDeliveryMark reports whether d is a fence or drain mark, not a delivery.
func isDeliveryMark(d *protocol.Delivery) bool {
	return d == deliveryFenceMark || d.Message == drainMarkMessage
}

// fenceDeliveries returns once no delivery the delivery loop took before the
// call can still reach the wire. A cancel or close path removes the consumer
// from its channel, then calls this before it writes its reply: every delivery
// for that consumer is then either on the wire before the reply or dropped,
// because ConsumersDirty is set before the mark, so the loop rediscovers
// consumers before it reads the fan-in again. RabbitMQ gives the same
// guarantee by having the queue send cancel-ok on the channel's behalf
// (rabbit_channel.erl cancel_consumer/4). The loop pays nothing for this
// outside its miss branch.
func (s *Server) fenceDeliveries(conn *protocol.Connection) {
	conn.ConsumersDirty.Store(true)
	v, ok := s.runtimes.Load(conn)
	if !ok {
		return
	}
	rt := v.(*connRuntime)
	done := make(chan struct{})
	rt.fenceMu.Lock()
	fanIn := rt.fenceFanIn
	if fanIn == nil {
		rt.fenceMu.Unlock()
		return
	}
	rt.fenceWaiters = append(rt.fenceWaiters, done)
	rt.fenceMu.Unlock()
	select {
	case fanIn <- deliveryFenceMark:
	case <-done: // an earlier mark, or the loop's exit, passed this fence
		return
	}
	<-done
}

// passDeliveryFence releases every fence registered so far. The loop calls it
// only with nothing in flight and before its next ConsumersDirty check.
func (rt *connRuntime) passDeliveryFence() {
	rt.fenceMu.Lock()
	waiters := rt.fenceWaiters
	rt.fenceWaiters = nil
	rt.fenceMu.Unlock()
	for _, done := range waiters {
		close(done)
	}
}

// drainConsumerDeliveries returns once every delivery a cancelled consumer's
// dispatcher handed over is on the wire. The dispatcher has exited and the
// consumer is still on its channel, so its forwarder carries a mark behind its
// last delivery and the loop writes each of them before it reaches the mark.
// RabbitMQ delivers what the queue sent before the cancel ahead of cancel-ok
// (rabbit_channel.erl cancel_consumer/4); an auto-ack delivery is already
// settled, so dropping it would lose the message, and a manual-ack one stays
// the channel's to settle.
func (s *Server) drainConsumerDeliveries(conn *protocol.Connection, consumer *protocol.Consumer) {
	v, ok := s.runtimes.Load(conn)
	if !ok {
		return
	}
	rt := v.(*connRuntime)
	mark := &protocol.Delivery{Message: drainMarkMessage}
	done := make(chan struct{})
	rt.fenceMu.Lock()
	if rt.fenceFanIn == nil {
		rt.fenceMu.Unlock()
		return
	}
	if rt.drainWaiters == nil {
		rt.drainWaiters = make(map[*protocol.Delivery]chan struct{})
	}
	rt.drainWaiters[mark] = done
	rt.fenceMu.Unlock()
	// A consumer the loop has not discovered yet gets its forwarder now.
	conn.ConsumersDirty.Store(true)
	select {
	case consumer.Messages <- mark:
	case <-done: // the loop exited
		return
	}
	<-done
}

// passDrainMark releases the cancel that sent mark.
func (rt *connRuntime) passDrainMark(mark *protocol.Delivery) {
	rt.fenceMu.Lock()
	done := rt.drainWaiters[mark]
	delete(rt.drainWaiters, mark)
	rt.fenceMu.Unlock()
	if done != nil {
		close(done)
	}
}

// passDeliveryMark passes a fence or drain mark the loop took from the
// fan-in. It reports false for a delivery.
func (rt *connRuntime) passDeliveryMark(delivery *protocol.Delivery) bool {
	switch {
	case delivery == deliveryFenceMark:
		rt.passDeliveryFence()
	case delivery.Message == drainMarkMessage:
		rt.passDrainMark(delivery)
	default:
		return false
	}
	return true
}

// forwardConsumerMessages runs in a per-consumer goroutine, forwarding
// deliveries from the consumer's Messages channel to the shared fan-in
// channel. Exits when the Messages channel is closed or stop is signaled,
// returning the number of auto-ack deliveries it could not forward.
// Sends *protocol.Delivery directly (no wrapper) to avoid per-message
// heap allocations. Delivery.ConsumerID is what the fan-in loop routes by,
// and the client-visible wire tag is read once per consumer off consumerInfo.tag.
//
// Flow control: before forwarding, a single atomic load of channel.FlowActive
// gates the send. When flow is inactive the goroutine parks on FlowWake until
// flow resumes, the consumer is cancelled, or stop closes (zero overhead in the
// common active case).
func forwardConsumerMessages(channel *protocol.Channel, msgChan chan *protocol.Delivery, cancelled <-chan struct{}, fanIn chan<- *protocol.Delivery, stop <-chan struct{}) int {
	for {
		select {
		case delivery, ok := <-msgChan:
			if !ok {
				return 0
			}
		flow:
			for !channel.FlowActive.Load() {
				select {
				case <-channel.FlowWake:
				case <-cancelled:
					// A cancelled consumer's deliveries drain before cancel-ok.
					break flow
				case <-stop:
					return releaseDiscardedDelivery(delivery)
				}
			}
			select {
			case fanIn <- delivery:
			case <-stop:
				return releaseDiscardedDelivery(delivery)
			}
		case <-stop:
			return 0
		}
	}
}

// Auto-ack deliveries that are discarded cannot be recovered by broker teardown.
func releaseDiscardedDelivery(delivery *protocol.Delivery) int {
	delivery.ReleaseBody()
	if delivery != nil && delivery.NoAck {
		return 1
	}
	return 0
}

func drainConsumerBodyLeases(messages <-chan *protocol.Delivery) (dropped int) {
	// A stopping forwarder may still have a producer. Bound cleanup to the
	// current buffer so joining the forwarder cannot depend on producer exit.
	for range len(messages) {
		select {
		case delivery, ok := <-messages:
			if !ok {
				return dropped
			}
			dropped += releaseDiscardedDelivery(delivery)
		default:
			return dropped
		}
	}
	return dropped
}

func (s *Server) recordDiscardedAutoAckDeliveries(dropped int) {
	if dropped != 0 && s.MetricsCollector != nil {
		s.MetricsCollector.RecordDeliveriesDropped(DeliveryDropConsumerRemoved, dropped)
	}
}

// discoverConsumers scans all channels on the connection for consumers,
// starting forwarder goroutines for new ones and stopping forwarders for
// consumers that have been removed. The activeIDs map is reused across
// calls (cleared in-place) to avoid per-iteration heap allocations.
//
// Keyed by the broker-internal consumer identity, NOT the wire tag: a
// connection may hold two channels whose consumers legitimately present the
// same tag (AMQP 0-9-1 scopes the tag per channel), and a tag-keyed table
// collapses them into one entry; one forwarder never started, one consumer's
// deliveries written to the other's channel.
func (s *Server) discoverConsumers(
	rt *connRuntime,
	consumerInfos map[string]*consumerInfo,
	forwarders map[string]chan struct{},
	activeIDs map[string]struct{},
	fanIn chan<- *protocol.Delivery,
) {
	conn := rt.conn
	for k := range activeIDs {
		delete(activeIDs, k)
	}

	conn.Channels.Range(func(key, value interface{}) bool {
		channel := value.(*protocol.Channel)
		channel.Mutex.RLock()
		for _, consumer := range channel.Consumers {
			activeIDs[consumer.ID] = struct{}{}
			if _, exists := consumerInfos[consumer.ID]; !exists {
				consumerInfos[consumer.ID] = &consumerInfo{channel: channel, tag: consumer.Tag}
				stop := make(chan struct{})
				forwarders[consumer.ID] = stop
				rt.deliveryForwarders.Add(1)
				s.goConn(rt, "forwarder", func() {
					defer rt.deliveryForwarders.Done()
					dropped := forwardConsumerMessages(channel, consumer.Messages, consumer.Cancel, fanIn, stop)
					if consumer.NoAck {
						dropped += drainConsumerBodyLeases(consumer.Messages)
					}
					s.recordDiscardedAutoAckDeliveries(dropped)
				})
				s.Log.Debug("Started forwarder for consumer",
					zap.String("consumer_tag", consumer.Tag),
					zap.String("consumer_id", consumer.ID),
					zap.String("queue", consumer.Queue))
			}
		}
		channel.Mutex.RUnlock()
		return true
	})

	for id := range consumerInfos {
		if _, active := activeIDs[id]; !active {
			close(forwarders[id])
			delete(forwarders, id)
			delete(consumerInfos, id)
			s.Log.Debug("Removed stale consumer from delivery loop",
				zap.String("consumer_id", id))
		}
	}
}

// consumerDeliveryLoop continuously reads from consumer channels and sends
// messages to clients. Uses a fan-in channel pattern: each consumer has a
// forwarding goroutine that sends deliveries to a shared channel, replacing
// the O(N) reflect.Select approach with a simple O(1) channel select.
//
// Consumer discovery is gated by an atomic dirty flag on the connection
// (ConsumersDirty). The loop only re-scans channels when the flag is set,
// avoiding O(channels × consumers) work every iteration. A periodic timeout
// acts as a safety net to self-heal if a flag-set is missed.
func (s *Server) consumerDeliveryLoop(rt *connRuntime) {
	conn := rt.conn
	s.Log.Debug("Starting consumer delivery loop", zap.String("connection_id", conn.ID))

	consumerInfos := make(map[string]*consumerInfo)
	forwarders := make(map[string]chan struct{})
	activeIDs := make(map[string]struct{})

	const fanInBufferSize = 1000
	fanIn := make(chan *protocol.Delivery, fanInBufferSize)

	selectTimeout := time.Duration(s.Config.Engine.ConsumerSelectTimeoutMS) * time.Millisecond
	if selectTimeout <= 0 {
		selectTimeout = 500 * time.Microsecond
	}
	maxBatchSize := s.Config.Engine.ConsumerMaxBatchSize
	if maxBatchSize <= 0 {
		maxBatchSize = 100
	}

	timeout := time.NewTimer(selectTimeout)
	defer timeout.Stop()

	rt.fenceMu.Lock()
	rt.fenceFanIn = fanIn
	rt.fenceMu.Unlock()
	// Runs first among the deferred calls: once the loop returns, nothing it
	// took can reach the wire, so every fence is passed.
	defer func() {
		rt.fenceMu.Lock()
		rt.fenceFanIn = nil
		drains := rt.drainWaiters
		rt.drainWaiters = nil
		rt.fenceMu.Unlock()
		rt.passDeliveryFence()
		for _, done := range drains {
			close(done)
		}
	}()

	stopAllForwarders := func() {
		for id, stop := range forwarders {
			close(stop)
			delete(forwarders, id)
		}
	}
	defer func() {
		stopAllForwarders()
		rt.deliveryForwarders.Wait()
		s.recordDiscardedAutoAckDeliveries(drainConsumerBodyLeases(fanIn))
	}()

	batch := make([]*protocol.Delivery, 0, maxBatchSize)
	extras := make([]*protocol.Delivery, 0, maxBatchSize)
	defer func() {
		protocol.ReleaseDeliveryBodies(batch)
		protocol.ReleaseDeliveryBodies(extras)
	}()

	for {
		if conn.Closed.Load() {
			s.Log.Debug("Connection closed, stopping consumer delivery loop", zap.String("connection_id", conn.ID))
			return
		}
		select {
		case <-conn.Done:
			return
		default:
		}

		if conn.ConsumersDirty.Swap(false) {
			s.discoverConsumers(rt, consumerInfos, forwarders, activeIDs, fanIn)
		}

		if len(consumerInfos) == 0 {
			s.recordDiscardedAutoAckDeliveries(drainConsumerBodyLeases(fanIn))
			// The drain may have taken a fence mark; nothing is in flight.
			rt.passDeliveryFence()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		if !timeout.Stop() {
			select {
			case <-timeout.C:
			default:
			}
		}
		timeout.Reset(selectTimeout)

		select {
		case <-timeout.C:
			conn.ConsumersDirty.Store(true)
			continue

		case delivery, ok := <-fanIn:
			if !ok {
				// Fan-in channel closed (shouldn't happen, but handle gracefully)
				return
			}

			info, exists := consumerInfos[delivery.ConsumerID]
			if !exists {
				if rt.passDeliveryMark(delivery) {
					continue
				}
				delivery.ReleaseBody()
				// Consumer was removed after forwarding; the delivery is
				// dropped without requeue. This is a SILENT message-loss path:
				// it is counted explicitly so the loss is never invisible.
				if s.MetricsCollector != nil {
					s.MetricsCollector.RecordDeliveriesDropped(DeliveryDropConsumerRemoved, 1)
				}
				continue
			}

			// Try to collect more messages from the fan-in channel (non-blocking)
			batch = batch[:0]
			batch = append(batch, delivery)
			extras = extras[:0]

		draining:
			for len(batch)+len(extras) < maxBatchSize {
				select {
				case extra, ok := <-fanIn:
					if !ok {
						break draining
					}
					if extra.ConsumerID == delivery.ConsumerID {
						batch = append(batch, extra)
					} else {
						extras = append(extras, extra)
					}
				default:
					break draining
				}
			}

			// Send the batch. The wire tag comes from the routing entry, not
			// from the delivery: the delivery carries the internal identity.
			err := s.sendBatchedDeliveries(conn, info.channel.ID, info.tag, batch)
			if err != nil {
				if s.MetricsCollector != nil {
					s.MetricsCollector.RecordDeliverySendError()
				}
				s.Log.Error("Failed to send batched deliveries",
					zap.Error(err),
					zap.String("consumer_tag", info.tag),
					zap.Int("batch_size", len(batch)),
					zap.Int("extras", len(extras)))
				conn.Closed.Store(true)
				s.requeueFailedDeliveries(batch, extras)
				return
			}

			// Process any extras from other consumers
			if !s.sendExtraDeliveries(rt, consumerInfos, extras) {
				return
			}

			// Clear references to avoid retaining Delivery pointers
			for i := range batch {
				batch[i] = nil
			}
			for i := range extras {
				extras[i] = nil
			}
		}
	}
}

// sendExtraDeliveries forwards fan-in deliveries that were drained alongside a
// batch but belong to OTHER consumers, one send per delivery. It reports false
// when a TCP write error closed the connection (the caller must return).
//
// The per-consumer send and the error cleanup deliberately mirror the main
// batch path above so the two cannot drift. A fence or drain mark among the
// extras is passed after the last extra is written, when nothing is in flight.
func (s *Server) sendExtraDeliveries(rt *connRuntime, consumerInfos map[string]*consumerInfo, extras []*protocol.Delivery) bool {
	conn := rt.conn
	var marks []*protocol.Delivery
	for i := 0; i < len(extras); i++ {
		extra := extras[i]
		extraInfo, exists := consumerInfos[extra.ConsumerID]
		if !exists {
			if isDeliveryMark(extra) {
				marks = append(marks, extra)
				continue
			}
			extra.ReleaseBody()
			// The consumer was removed after its delivery was forwarded. The
			// delivery is dropped without requeue; for a NoAck consumer the
			// broker already settled and deleted it on enqueue, so this fan-in
			// copy is the ONLY copy. Counted explicitly so the loss is never
			// invisible, exactly as the main dispatch path does.
			if s.MetricsCollector != nil {
				s.MetricsCollector.RecordDeliveriesDropped(DeliveryDropConsumerRemoved, 1)
			}
			continue
		}
		err := s.sendBatchedDeliveries(conn, extraInfo.channel.ID, extraInfo.tag, []*protocol.Delivery{extra})
		if err != nil {
			if s.MetricsCollector != nil {
				s.MetricsCollector.RecordDeliverySendError()
			}
			s.Log.Error("Failed to send batched deliveries",
				zap.Error(err),
				zap.String("consumer_tag", extraInfo.tag),
				zap.Int("remaining_extras", len(extras)-i))
			conn.Closed.Store(true)
			s.requeueFailedDeliveries(nil, extras[i:])
			return false
		}
	}
	for _, mark := range marks {
		rt.passDeliveryMark(mark)
	}
	return true
}

// requeueFailedDeliveries requeues batch and extra deliveries after a TCP
// write error. Each delivery is requeued via RejectMessage(consumerID,
// deliveryTag, true). The deliveryIndex.LoadAndDelete guard in RejectMessage
// ensures no double-requeue with the connection teardown's UnregisterConsumer
// cleanup (step 7), which also uses LoadAndDelete on the same index.
func (s *Server) requeueFailedDeliveries(batch []*protocol.Delivery, extras []*protocol.Delivery) {
	var requeued, dropped int
	count := func(d *protocol.Delivery) {
		if isDeliveryMark(d) {
			return // a fence or drain mark: the loop's exit passes it
		}
		defer d.ReleaseBody()
		if s.requeueSingleDelivery(d) {
			requeued++
		} else {
			dropped++
		}
	}
	for _, d := range batch {
		count(d)
	}
	for _, d := range extras {
		count(d)
	}
	if s.MetricsCollector != nil {
		// Count what was ACTUALLY requeued, not what was handed to the path:
		// a delivery whose consumer vanished is stranded otherwise (neither
		// requeued nor counted anywhere). The remainder is a bounded
		// consumer_removed delivery loss.
		s.MetricsCollector.RecordDeliveriesRequeued(DeliveryRequeueWriteError, requeued)
		s.MetricsCollector.RecordDeliveriesDropped(DeliveryDropConsumerRemoved, dropped)
	}
}

// requeueSingleDelivery requeues one failed delivery and reports whether the
// requeue actually landed: true only when a live consumer was found AND
// RejectMessage returned nil. A vanished consumer (no delivery-index entry) or
// a failed RejectMessage returns false, so the caller counts it as a drop
// rather than silently stranding it.
//
// A false return is counted as a consumer_removed drop, but it is NOT by itself
// proof the message was lost: UnregisterConsumer (connection teardown, step 7)
// may already have requeued this delivery tag and cleared the delivery index
// with the same LoadAndDelete guard, in which case the tag is simply no longer
// resolvable here. The counter is an upper bound on stranded deliveries, which
// is the safe direction for an operator; it never understates loss.
func (s *Server) requeueSingleDelivery(d *protocol.Delivery) bool {
	if d == nil {
		return false
	}
	consumerID, ok := s.Broker.GetConsumerForDelivery(d.DeliveryTag)
	if !ok {
		// No live consumer resolves the tag: either the consumer vanished (the
		// delivery is stranded) or teardown's UnregisterConsumer already
		// requeued it. Either way this path cannot requeue; the caller counts
		// it and the counter is an upper bound, not certain data loss.
		return false
	}
	if err := s.Broker.RejectMessage(consumerID, d.DeliveryTag, true); err != nil {
		s.Log.Warn("Failed to requeue delivery on write error",
			zap.Uint64("delivery_tag", d.DeliveryTag),
			zap.String("consumer_id", consumerID),
			zap.Error(err))
		return false
	}
	return true
}
