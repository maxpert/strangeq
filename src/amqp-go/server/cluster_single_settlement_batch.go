package server

import (
	"slices"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
)

const (
	clusterSettlementGatherDelay        = 125 * time.Microsecond
	clusterSettlementGatherLimit        = 8
	clusterBarrierSettlementGatherDelay = 250 * time.Microsecond
	clusterBarrierSettlementGatherLimit = 32
)

// The frame processor owns this list. Tags retain the client's exact frame
// order, including gaps between settled deliveries. A run uses one wire method.
type clusterSingleSettlementBatch struct {
	broker    *ClusterBroker
	channelID uint16
	methodID  uint16
	tags      [clusterqueue.MaxSettlementBatch]uint64
	// readAts[i] is when the reader parsed tags[i]'s frame (stagetrace).
	readAts     [clusterqueue.MaxSettlementBatch]int64
	count       int
	gatherDelay time.Duration
	gatherLimit int
	gatherTimer *time.Timer
	gatherReady <-chan time.Time
	gatherUntil time.Time
}

func singleSettlementFrame(frame *protocol.Frame) (uint64, uint16) {
	class, method, ok := methodIDs(frame)
	if !ok || frame.Channel == 0 || class != 60 {
		return 0, 0
	}
	args := frame.Payload[4:]
	switch method {
	case protocol.BasicAck:
		tag, multiple, err := parseBasicAckArgs(args)
		if err == nil && !multiple {
			return tag, method
		}
	case protocol.BasicReject:
		tag, requeue, err := parseBasicRejectArgs(args)
		if err == nil && !requeue {
			return tag, method
		}
	case protocol.BasicNack:
		tag, multiple, requeue, err := parseBasicNackArgs(args)
		if err == nil && !multiple && !requeue {
			return tag, method
		}
	}
	return 0, 0
}

func (a *clusterSingleSettlementBatch) add(channelID, methodID uint16, tag uint64, readAt int64) {
	a.channelID = channelID
	a.methodID = methodID
	a.tags[a.count] = tag
	a.readAts[a.count] = readAt
	a.count++
}

func (a *clusterSingleSettlementBatch) gatherSignal() <-chan time.Time {
	if a == nil {
		return nil
	}
	return a.gatherReady
}

func (a *clusterSingleSettlementBatch) gatherExpired() bool {
	return a.gatherReady != nil && !time.Now().Before(a.gatherUntil)
}

// Wait once at a transient idle point for another small wave of exact settlements.
// Larger runs already amortize the durable mutation and flush at idle.
func (a *clusterSingleSettlementBatch) waitAtIdle() bool {
	if a.count >= a.gatherLimit {
		return false
	}
	if a.gatherReady != nil {
		return !a.gatherExpired()
	}
	a.gatherUntil = time.Now().Add(a.gatherDelay)
	wait := time.Until(a.gatherUntil)
	if a.gatherTimer == nil {
		a.gatherTimer = time.NewTimer(wait)
	} else {
		a.gatherTimer.Reset(wait)
	}
	a.gatherReady = a.gatherTimer.C
	return true
}

// settlesEveryOutstanding reports whether the batch holds every delivery its
// channel still awaits a settlement for. A gather could then only wait for
// deliveries that do not exist yet, and they need the credit this batch frees.
func (a *clusterSingleSettlementBatch) settlesEveryOutstanding(channel *protocol.Channel) bool {
	return channel != nil && channel.OutstandingWireTags() <= a.count
}

func (a *clusterSingleSettlementBatch) stopGather() {
	if a.gatherReady != nil {
		a.gatherTimer.Stop()
		a.gatherReady = nil
	}
}

func (s *Server) flushClusterSingleSettlements(rt *connRuntime, batch *clusterSingleSettlementBatch) bool {
	if batch == nil || batch.count == 0 {
		return false
	}
	batch.stopGather()
	tags, readAts := batch.tags[:batch.count], batch.readAts[:batch.count]
	batch.count = 0
	if rt.connClosing.Load() || rt.isChannelClosing(batch.channelID) {
		return false
	}
	// A closed socket still lets validated settlements settle: the teardown
	// commits a session's queue before it releases the session.
	closed := rt.conn.Closed.Load()
	if err := s.settleClusterSingleFrames(rt.conn, batch.broker, batch.channelID, batch.methodID, tags, readAts, closed); err != nil {
		return s.handleFrameError(rt, frameCtx{channel: batch.channelID, classID: 60, methodID: batch.methodID}, err, true)
	}
	return false
}

// settleBufferedOnDone runs when the connection ends: the settlements the
// client already sent still settle, queued or synchronously. Every other
// buffered frame is dropped.
func (s *Server) settleBufferedOnDone(rt *connRuntime, batch *clusterSingleSettlementBatch) {
	if batch == nil {
		return
	}
	conn := rt.conn
	s.flushClusterSingleSettlements(rt, batch)
	for {
		select {
		case frame, ok := <-conn.FrameQueue:
			if !ok {
				s.flushClusterSingleSettlements(rt, batch)
				return
			}
			tag, method := singleSettlementFrame(frame)
			if method != 0 {
				if s.transactional(conn, frame.Channel) {
					method = 0
				}
			}
			if method == 0 {
				continue
			}
			if batch.count != 0 && (batch.methodID != method || batch.channelID != frame.Channel) {
				s.flushClusterSingleSettlements(rt, batch)
			}
			batch.add(frame.Channel, method, tag, frame.ReadAt)
			s.releaseFrameBudget(conn, frameCost(frame))
			protocol.PutFrame(frame)
			if batch.count == len(batch.tags) {
				s.flushClusterSingleSettlements(rt, batch)
			}
		default:
			s.flushClusterSingleSettlements(rt, batch)
			return
		}
	}
}

type settleOutcome uint8

const (
	settleQueued     settleOutcome = iota // queued for the session's dispatcher; wire tag taken
	settleIgnored                         // the consumer session ended; wire tag taken and counted
	settleSync                            // not queueable: settle it synchronously; wire tag kept
	settleMissing                         // known wire tag with no delivery entry; wire tag kept
	settleFlushFirst                      // a synchronous run must commit before this tag queues
)

// queueSettle validates the leading tag, then queues as many consecutive tags
// for that same asynchronous consumer session as possible before waking it.
// syncPending means earlier tags must settle synchronously first. readAts[i]
// is when the reader parsed tags[i]'s frame.
func (b *ClusterBroker) queueSettle(
	channel *protocol.Channel,
	tags []uint64,
	ref protocol.WireDeliveryRef,
	kind clusterqueue.QueueCommandKind,
	syncPending bool,
	readAts []int64,
) (outcome settleOutcome, count int) {
	b.mu.Lock()
	session, attempt, outcome := b.queueSettleTargetLocked(ref, syncPending)
	if outcome != settleQueued {
		b.mu.Unlock()
		if outcome == settleIgnored {
			channel.TakeWireTag(tags[0])
			b.lateSettlesIgnored.Add(1)
			return settleIgnored, 1
		}
		return outcome, 0
	}
	attempts := [clusterqueue.MaxSettlementBatch]clusterqueue.AttemptID{attempt}
	ids := [clusterqueue.MaxSettlementBatch]uint64{ref.MsgID}
	count = 1
	for _, tag := range tags[1:min(len(tags), len(attempts))] {
		next, known := channel.ResolveWireTag(tag)
		if !known || next.IsGet {
			break
		}
		entry, found := b.deliveries[next.MsgID]
		if !found || entry.Session != session || entry.Consumer != next.ConsumerID {
			break
		}
		delete(b.deliveries, next.MsgID)
		attempts[count] = entry.Attempt
		ids[count] = next.MsgID
		count++
	}
	wake := session.settles.push(kind, attempts[:count])
	b.mu.Unlock()
	for i, attempt := range attempts[:count] {
		if stagetrace.SampledID(ids[i]) {
			session.traceQueued(attempt, b.stageTraces.Take(ids[i]), readAts[i])
		}
	}
	for _, tag := range tags[:count] {
		channel.TakeWireTag(tag)
	}
	session.wakeSettles(wake)
	return settleQueued, count
}

// queueSettleTargetLocked validates and takes the leading delivery. The caller
// holds b.mu; follow-on compatible tags are collected by queueSettle.
func (b *ClusterBroker) queueSettleTargetLocked(
	ref protocol.WireDeliveryRef,
	syncPending bool,
) (*clusterSession, clusterqueue.AttemptID, settleOutcome) {
	delivery, ok := b.deliveries[ref.MsgID]
	if !ok || delivery.Consumer != ref.ConsumerID {
		record, ended := b.ended[ref.MsgID]
		if !ok && ended && record.consumer == ref.ConsumerID {
			if syncPending {
				return nil, 0, settleFlushFirst
			}
			b.forgetEndedLocked(ref.MsgID)
			return nil, 0, settleIgnored
		}
		return nil, 0, settleMissing
	}
	session := delivery.Session
	if ref.IsGet || session.settles == nil || session.stopped != nil {
		// A cancelled consumer has no dispatcher to commit a queue.
		return nil, 0, settleSync
	}
	if syncPending {
		return nil, 0, settleFlushFirst
	}
	delete(b.deliveries, ref.MsgID)
	if session.ctx.Err() != nil {
		return nil, 0, settleIgnored
	}
	return session, delivery.Attempt, settleQueued
}

// settleClusterSingleFrames settles single acks, rejects or nacks in frame
// order. A tag of a default-mode manual consumer is validated here and queued
// for its session's dispatcher; the frame processor never waits for that
// commit. Anything else settles synchronously, as a run, before a later queued
// tag. An unknown tag is a channel error once the earlier tags are handled.
// closed means the socket is gone: tags still queue or settle, and a failure
// or an unknown tag ends the work without an error. readAts[i] is when the
// reader parsed tags[i]'s frame.
//
//nolint:gocyclo // Settlement hot path: queued and synchronous settles must keep frame order in one loop.
func (s *Server) settleClusterSingleFrames(
	conn *protocol.Connection, broker *ClusterBroker, channelID, methodID uint16, tags []uint64, readAts []int64, closed bool,
) error {
	channel := s.wireChannel(conn, channelID)
	if channel == nil {
		return nil
	}
	kind := clusterqueue.AckMessage
	if methodID != protocol.BasicAck {
		kind = clusterqueue.DropMessage
	}
	queued := 0
	defer func() {
		if s.MetricsCollector == nil || queued == 0 {
			return
		}
		if kind == clusterqueue.AckMessage {
			s.MetricsCollector.RecordMessagesAcknowledged(queued)
		} else {
			s.MetricsCollector.RecordMessagesRejected(queued)
		}
	}()

	// tags[start:i] is the pending synchronous run, and refs its delivery refs.
	var refs [clusterqueue.MaxSettlementBatch]protocol.WireDeliveryRef
	start := 0
	flushRun := func(end int) error {
		settled := 0
		for start+settled < end {
			count, err := broker.settleWireRun(connContext(channel.Connection), kind, refs[settled:end-start])
			for _, tag := range tags[start+settled : start+settled+count] {
				channel.TakeWireTag(tag)
			}
			settled += count
			if s.MetricsCollector != nil && count != 0 {
				if kind == clusterqueue.AckMessage {
					s.MetricsCollector.RecordMessagesAcknowledged(count)
				} else {
					s.MetricsCollector.RecordMessagesRejected(count)
				}
			}
			if err != nil {
				// The ordinary individual settlement path consumes the failed known tag
				// before calling the broker. Later tags remain outstanding.
				channel.TakeWireTag(tags[start+settled])
				if closed {
					// No one is left to tell; the teardown requeues the rest.
					start = end
					return nil
				}
				return err
			}
		}
		start = end
		return nil
	}

	for i := 0; i < len(tags); {
		tag := tags[i]
		ref, ok := channel.ResolveWireTag(tag)
		if !ok || slices.Contains(tags[start:i], tag) {
			if err := flushRun(i); err != nil {
				return err
			}
			if closed {
				return nil
			}
			return s.unknownDeliveryTag(conn, channelID, tag, methodID)
		}
		outcome, count := broker.queueSettle(channel, tags[i:], ref, kind, i > start, readAts[i:])
		switch outcome {
		case settleFlushFirst:
			if err := flushRun(i); err != nil {
				return err
			}
		case settleQueued:
			queued += count
			i += count
			start = i
		case settleIgnored:
			i++
			start = i
		case settleSync:
			refs[i-start] = ref
			i++
		case settleMissing:
			if err := flushRun(i); err != nil {
				return err
			}
			channel.TakeWireTag(tag)
			if closed {
				return nil
			}
			return clusterqueue.ErrUnknownAttempt
		}
	}
	return flushRun(len(tags))
}
