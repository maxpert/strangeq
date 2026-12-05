package server

import (
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"go.uber.org/zap"
)

// maxAckFramePayload bounds a basic.ack/nack/reject payload (exactly
// 4+8+1 = 13 bytes on the wire). An "ack" is classified by class/method only,
// so without this a malicious 128KiB ack payload would be accepted into the
// 4096-slot AckQueue (512MiB per connection).
const maxAckFramePayload = 64

// frameQueueByteBudget bounds the bytes a connection's reader may buffer in
// its FrameQueue ahead of the frame processor: one full publish batch
// (clusterqueue.MaxPublishBatchBytes) for every batch the connection may keep
// in flight (ClusterBroker.publishWindowLimit), plus one frame of the size
// negotiated with the client, charged as frameCost charges it. The batch term
// is the floor: the processor issues the next batch from what queued while the
// earlier ones were in flight, so a smaller budget starves batches. On a lone
// process-durability node, and on a broker that is not a cluster, one batch is
// in flight at a time, so the budget is one batch. Wherever batches pipeline,
// on a quorum node and on a lone flush or barrier node, a connection keeps up
// to a window of 16 in flight, and a budget of one batch kept that window
// from filling: each barrier sync covered half the messages it did with the
// window full. The frame term lets the frame that completes a batch in. A
// frame larger than a batch cannot share one, so the frame term is clamped to
// the batch size; a frame over the whole budget still goes in alone, since
// frameBudgetAllows always admits into an empty queue.
//
// It replaces a fixed 32 MiB budget. At 64 KiB bodies that held about 490
// publishes on a lone node, and every publish waited about 16 ms in the queue
// for its confirm. RabbitMQ bounds the same stage with credit_flow, 400
// publishes per reader and channel pair, and its stages outrun the client, so
// nothing stands there.
//
// The frame_max is negotiated by the handshake before the reader and the
// processor start, but the window can change while frames are queued: a lone
// node stops committing locally when a peer is activated, and starts again if
// the activation fails (cluster local_node.go). That is safe in both
// directions. Every admit and release moves FrameQueueBytes by the frame's own
// frameCost, so the budget only decides and never accounts. After a rise the
// queue is under the new budget and the reader admits. After a fall the reader
// parks, and the processor drains every queued frame, so the queue reaches half
// of any budget and the release wakes it. Every admit site and the release
// read the budget here, so at any moment they agree.
func (s *Server) frameQueueByteBudget(conn *protocol.Connection) int64 {
	if s.frameQueueByteBudgetOverride > 0 {
		return s.frameQueueByteBudgetOverride
	}
	broker, _ := s.Broker.(*ClusterBroker) // nil: not a cluster, a window of 1
	batches := int64(broker.publishWindowLimit())
	frame := min(int64(frameMaxForLease(conn)), clusterqueue.MaxPublishBatchBytes)
	return batches*clusterqueue.MaxPublishBatchBytes + frame + frameChargeOverhead
}

// frameChargeOverhead is what frameCost adds to a frame's payload for the
// *Frame struct and channel bookkeeping.
const frameChargeOverhead = 64

// frameCost is the budget charge for a queued frame.
func frameCost(f *protocol.Frame) int64 { return int64(f.Size) + frameChargeOverhead }

// frameBudgetAllows always admits into an EMPTY queue so a single frame larger
// than the budget can never deadlock.
func (s *Server) frameBudgetAllows(conn *protocol.Connection, cost int64) bool {
	q := conn.FrameQueueBytes.Load()
	return q <= 0 || q+cost <= s.frameQueueByteBudget(conn)
}

// releaseFrameBudget returns cost to the budget after the processor finishes
// with a frame. It pokes FrameBudgetWake once the queue is at or below half
// the budget, so a parked reader is woken to refill half a budget at once
// rather than one frame per release; RabbitMQ's credit_flow grants a blocked
// sender credit back in chunks the same way (200 of its 400).
//
// It pokes on every release at or below the mark, not only on the downward
// crossing. The reader parks when q > 0 && q+cost > budget, which can happen
// with q already below the mark (a frame larger than half the budget), and a
// crossing-only poke would then never fire. The processor drains every queued
// frame, so the queue always reaches the mark. The poke is a cap-1
// non-blocking send.
func (s *Server) releaseFrameBudget(conn *protocol.Connection, cost int64) {
	n := conn.FrameQueueBytes.Add(-cost)
	if n <= s.frameQueueByteBudget(conn)/2 {
		select {
		case conn.FrameBudgetWake <- struct{}{}:
		default:
		}
	}
}

// admitOversizedAckFrame reports whether an ack-classified frame is within the
// ack payload bound. Oversized frames hard-close the connection with no
// connection.close frame (the reader must not write), the same pattern as the
// reader-overflow hard cap.
func (s *Server) admitOversizedAckFrame(conn *protocol.Connection, frame *protocol.Frame) bool {
	if len(frame.Payload) > maxAckFramePayload {
		s.Log.Warn("oversized ack frame; closing connection",
			zap.String("connection_id", conn.ID),
			zap.Int("payload_bytes", len(frame.Payload)))
		if s.MetricsCollector != nil {
			s.MetricsCollector.RecordConnectionError("oversized_ack")
		}
		s.recordConnectionClose(conn, ConnectionCloseOversizedAck)
		_ = conn.Conn.Close()
		return false
	}
	return true
}
