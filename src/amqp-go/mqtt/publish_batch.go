package mqtt

import (
	"bufio"
	"errors"
	"io"
	"net"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/internal/stagetrace"
)

const (
	mqttPublishBatchLimit = 32
	// The reader stages up to the store queue's admission bound before it
	// waits for outcomes, so a 64 KiB client window is read while the first
	// commit is in flight instead of in 1 MiB stop-and-wait steps.
	mqttPublishBatchBytesLimit = clusterQueuePublishPendingBytes
)

type mqttPublishBatch struct {
	store   *ClusterSessionStore
	queue   *ClusterQueueStore
	results [mqttPublishBatchLimit]<-chan error
	count   int
	pacer   *publishPacer
	// trace is the stage trace of the publish being staged, or nil. The
	// first durable submission of that publish takes it.
	trace *stagetrace.Trace
}

type mqttIngressRequest struct {
	durableOnly bool
	maxBytes    int
}

type mqttIngressResult struct {
	packet      Packet
	err         error
	barrier     bool
	packetBytes int
	readAt      int64 // stagetrace.Clock() as the packet was read off the socket
}

// mqttIngressReader is started only after a publish has staged durable work.
// It owns the buffered reader for each outstanding request so the read loop
// can wait for either the next packet or a durable outcome.
type mqttIngressReader struct {
	requests chan mqttIngressRequest
	results  chan mqttIngressResult
	pending  bool // read-loop owned
}

func batchableQoS1Header(header byte) bool {
	return header&^byte(0x08) == PacketPUBLISH<<4|0x02
}

func peekPacketBytes(reader *bufio.Reader) (int, error) {
	for n := 2; n <= 5; n++ {
		wire, err := reader.Peek(n)
		if err != nil {
			return 0, err
		}
		remaining, width, err := DecodeVarint(wire[1:])
		if err == nil {
			return 1 + width + int(remaining), nil
		}
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, err
		}
	}
	return 0, ErrMalformedRemainingLength
}

func (s *Server) startIngressReader(sess *clientSession) *mqttIngressReader {
	if sess.ingress != nil {
		return sess.ingress
	}
	in := &mqttIngressReader{
		requests: make(chan mqttIngressRequest),
		results:  make(chan mqttIngressResult, 1),
	}
	sess.ingress = in
	go func() {
		for {
			var req mqttIngressRequest
			select {
			case req = <-in.requests:
			case <-sess.done:
				return
			}

			packetBytes := 0
			if req.durableOnly {
				header, err := sess.reader.Peek(1)
				if err != nil {
					in.results <- mqttIngressResult{err: err}
					continue
				}
				if !batchableQoS1Header(header[0]) {
					in.results <- mqttIngressResult{barrier: true}
					continue
				}
				packetBytes, err = peekPacketBytes(sess.reader)
				if err != nil {
					in.results <- mqttIngressResult{err: err}
					continue
				}
				if packetBytes > req.maxBytes {
					in.results <- mqttIngressResult{barrier: true}
					continue
				}
			}

			packet, err := ReadPacket(sess.reader, sess.protocolLevel, s.cfg.MaxPacketSize)
			in.results <- mqttIngressResult{packet: packet, err: err, packetBytes: packetBytes, readAt: stagetrace.Clock()}
		}
	}()
	return in
}

func requestIngress(sess *clientSession, req mqttIngressRequest) bool {
	in := sess.ingress
	if in.pending {
		return true
	}
	select {
	case in.requests <- req:
		in.pending = true
		return true
	case <-sess.done:
		return false
	}
}

func receiveIngress(sess *clientSession) mqttIngressResult {
	in := sess.ingress
	select {
	case result := <-in.results:
		in.pending = false
		return result
	case <-sess.done:
		return mqttIngressResult{err: net.ErrClosed}
	}
}

// readIngressPacket returns the next packet and the stagetrace.Clock() at
// which it was read off the socket.
func (s *Server) readIngressPacket(sess *clientSession) (Packet, int64, error) {
	in := sess.ingress
	if in == nil {
		packet, err := ReadPacket(sess.reader, sess.protocolLevel, s.cfg.MaxPacketSize)
		return packet, stagetrace.Clock(), err
	}
	if !requestIngress(sess, mqttIngressRequest{}) {
		return nil, 0, net.ErrClosed
	}
	result := receiveIngress(sess)
	if result.err != nil {
		return nil, 0, result.err
	}
	if result.barrier {
		if !requestIngress(sess, mqttIngressRequest{}) {
			return nil, 0, net.ErrClosed
		}
		result = receiveIngress(sess)
	}
	return result.packet, result.readAt, result.err
}

func (s *Server) enqueueDurablePublish(
	clientID string,
	generation uint64,
	msg *OfflineMessage,
	target *clientSession,
	batch *mqttPublishBatch,
) error {
	ctx, cancel := s.storeContext()
	defer cancel()
	if batch != nil && batch.count < len(batch.results) {
		queue := clustermqtt.SessionQueueName(clientID, generation)
		var onCommit func()
		if target != nil {
			onCommit = func() { s.scheduleCommittedOfflineRefill(target) }
		}
		trace := batch.trace
		batch.trace = nil
		result, err := batch.queue.submitOffline(
			ctx, queue, msg, batch.store.messageTTL(msg.ExpiresAtUnixNS), trace, onCommit, batch.pacer,
		)
		if err == nil {
			batch.results[batch.count] = result
			batch.count++
		}
		return err
	}
	// Custom stores can retain the message after returning. Staged publishes
	// already own the encoded body created synchronously by submitOffline.
	msg.Payload = append([]byte(nil), msg.Payload...)
	msg.Properties = msg.Properties.Clone()
	err := s.cfg.PersistentStore.EnqueueOffline(ctx, clientID, generation, *msg)
	if err == nil && target != nil {
		s.scheduleCommittedOfflineRefill(target)
	}
	return err
}

func (s *Server) scheduleCommittedOfflineRefill(target *clientSession) {
	s.scheduleOfflineRefill(target)
	select {
	case <-target.done:
		s.refillReplacementSession(target)
	default:
		// If it closes later, reservation cleanup wakes the replacement.
	}
}

func bufferedPacket(reader *bufio.Reader, header, optionalFlags byte) bool {
	n := reader.Buffered()
	if n < 2 {
		return false
	}
	wire, _ := reader.Peek(min(n, 5))
	if wire[0]&^optionalFlags != header {
		return false
	}
	remaining, width, err := DecodeVarint(wire[1:])
	return err == nil && n >= 1+width+int(remaining)
}

// The ingress reader touches the buffer only while a request is outstanding.
// Decode complete buffered packets on the connection goroutine so a burst
// needs a handoff only when it crosses a socket read.
func (s *Server) readBufferedQoS1(sess *clientSession, room int) (mqttIngressResult, bool) {
	if sess.ingress != nil && sess.ingress.pending {
		return mqttIngressResult{}, false
	}
	n := sess.reader.Buffered()
	if n == 0 {
		return mqttIngressResult{}, false
	}
	wire, _ := sess.reader.Peek(min(n, 5))
	if !batchableQoS1Header(wire[0]) {
		return mqttIngressResult{barrier: true}, true
	}
	remaining, width, err := DecodeVarint(wire[1:])
	if err != nil {
		return mqttIngressResult{}, false
	}
	size := 1 + width + int(remaining)
	if size > room {
		return mqttIngressResult{barrier: true}, true
	}
	if n < size {
		return mqttIngressResult{}, false
	}
	packet, err := ReadPacket(sess.reader, sess.protocolLevel, s.cfg.MaxPacketSize)
	return mqttIngressResult{packet: packet, packetBytes: size, err: err, readAt: stagetrace.Clock()}, true
}

// handlePublishPacket handles first, read off the socket at readAt
// (stagetrace.Clock()).
func (s *Server) handlePublishPacket(sess *clientSession, first *PublishPacket, readAt int64) bool {
	if first.QoS != 1 || first.Retain {
		return s.handlePublish(sess, first)
	}
	store, ok := s.cfg.PersistentStore.(*ClusterSessionStore)
	if !ok {
		return s.handlePublish(sess, first)
	}
	queue, ok := store.offline.(*ClusterQueueStore)
	if !ok {
		return s.handlePublish(sess, first)
	}
	return s.handleBufferedPublishBatch(sess, first, readAt, store, queue)
}

// qos1Acked reports whether an MQTT 3.1.1 QoS 1 publish that ended with err
// is acknowledged. 3.1.1 has no negative PUBACK, so RabbitMQ acknowledges a
// publish whose target queue is gone and closes the connection on any other
// failure (rabbit_mqtt_processor.erl handle_down eol, deliver_to_queues error).
func qos1Acked(err error) bool {
	return err == nil || errors.Is(err, broker.ErrNoRoute)
}

//nolint:gocyclo // The batch state machine keeps admission, commit, and MQTT acknowledgments in wire order.
func (s *Server) handleBufferedPublishBatch(
	sess *clientSession,
	p *PublishPacket,
	readAt int64,
	store *ClusterSessionStore,
	queue *ClusterQueueStore,
) bool {
	batch := mqttPublishBatch{store: store, queue: queue, pacer: &sess.pacer}
	type pubAck struct {
		packetID uint16
		code     byte
		through  int
		staged   bool
		// trace is sampled and staged: released once its PUBACK is written,
		// abandoned (deferred) otherwise.
		trace *stagetrace.Trace
	}
	var replies [mqttPublishBatchLimit]pubAck
	var count, taken int
	defer func() {
		for i := range replies[:count] {
			replies[i].trace.Abandon()
		}
	}()
	var firstOutcome error
	var haveFirstOutcome bool
	// The first packet is already decoded before the durable path is known.
	// Account its retained memory conservatively; every subsequent packet is
	// checked by exact wire size before it is consumed.
	windowBytes := publishMemoryBytes(p) + clusterQueuePublishHeaderReserve
	v5 := sess.protocolLevel == ProtocolMQTT50
	valid := true
	for {
		taken++
		// RabbitMQ ignores a PUBLISH whose packet ID still awaits its queues'
		// confirms, before any other check (rabbit_mqtt_processor.erl
		// process_request PUBLISH). Its bytes still count toward the window.
		resent := false
		for _, reply := range replies[:count] {
			if reply.staged && reply.packetID == p.PacketID {
				resent = true
				break
			}
		}
		if !resent {
			if !IsValidTopicName(p.Topic) {
				valid = false
				break
			}
			code := ReasonSuccess
			staged := batch.count
			if stagetrace.Sample() {
				batch.trace = stagetrace.NewPublish(readAt)
			}
			trace := batch.trace
			if auth := s.cfg.Authenticator; auth != nil && !auth.AuthorizeMQTT(sess.username, sess.clientID, "publish", p.Topic, 1, false) {
				if !v5 {
					trace.Abandon()
					valid = false
					break
				}
				code = ReasonNotAuthorized
			} else if _, err := s.publishOriginWithBatch(p.Topic, p.Payload, 1, false, &p.Properties, true, sess.clientID, &batch); err != nil {
				if !v5 && !qos1Acked(err) {
					trace.Abandon()
					valid = false
					break
				}
				if v5 {
					code = ReasonUnspecifiedError
				}
			}
			replies[count] = pubAck{packetID: p.PacketID, code: code, through: batch.count, staged: batch.count > staged}
			if batch.trace == nil && replies[count].staged {
				replies[count].trace = trace // a durable submission took it
			} else {
				trace.Abandon()
			}
			batch.trace = nil
			count++
		}
		if count == len(replies) || batch.count == 0 || batch.count == len(batch.results) || windowBytes >= mqttPublishBatchBytesLimit {
			break
		}

		room := mqttPublishBatchBytesLimit - windowBytes
		result, buffered := s.readBufferedQoS1(sess, room)
		if !buffered {
			in := s.startIngressReader(sess)
			if !requestIngress(sess, mqttIngressRequest{durableOnly: true, maxBytes: room}) {
				return false
			}
			select {
			case result = <-in.results:
				in.pending = false
			case err := <-batch.results[0]:
				// Use the selected outcome in the ordered settlement below.
				firstOutcome, haveFirstOutcome = err, true
			case <-sess.done:
				return false
			}
			if haveFirstOutcome {
				break
			}
		}
		if result.err != nil {
			return false
		}
		if result.barrier {
			break
		}
		select {
		case <-sess.done:
			return false
		default:
		}
		if s.fenceSuperseded(sess) {
			return false
		}
		p, readAt = result.packet.(*PublishPacket), result.readAt
		windowBytes += result.packetBytes
	}

	sess.published.Add(uint64(taken)) // #nosec G115 -- taken is a positive packet count.
	first := 0
	var scratch [mqttPublishBatchLimit * 6]byte
	wire := scratch[:0]
	// written releases the traces of replies[:through], whose PUBACKs were
	// written.
	written := func(through int) {
		for i := range replies[:through] {
			replies[i].trace.Mark(stagetrace.Confirmed)
			replies[i].trace.Release()
			replies[i].trace = nil
		}
	}
	for r, reply := range replies[:count] {
		for _, result := range batch.results[first:reply.through] {
			var err error
			if haveFirstOutcome {
				err, haveFirstOutcome = firstOutcome, false
			} else {
				select {
				case err = <-result:
				default:
					// A subsequent queue write may be waiting for capacity.
					// Return any earlier durable acknowledgments first.
					if len(wire) != 0 {
						if sess.writePackets(wire) != nil {
							return false
						}
						wire = wire[:0]
						written(r)
					}
					select {
					case err = <-result:
					case <-sess.done:
						return false
					}
				}
			}
			if !v5 && !qos1Acked(err) {
				// The acknowledgments already earned go out; this publish
				// and the ones behind it get none, and the client sends
				// them again on its next connection.
				if len(wire) != 0 && sess.writePackets(wire) == nil {
					written(r)
				}
				return false
			}
			if v5 && err != nil && reply.code == ReasonSuccess {
				reply.code = ReasonUnspecifiedError
			}
		}
		first = reply.through
		wire = appendBarePubAck(wire, reply.packetID, reply.code)
	}
	if len(wire) != 0 && sess.writePackets(wire) != nil {
		return false
	}
	written(count)
	return valid
}
