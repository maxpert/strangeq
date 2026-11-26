package clusterqueue

import (
	"encoding/binary"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

const (
	MaxPublishBatchMessages = 64
	MaxPublishBatchBytes    = 1 << 20
	publishBatchLengthBytes = 4
)

// PublishRecord holds the two parts of a single message body. The encoder
// copies both into the final command without assembling an intermediate body.
type PublishRecord struct {
	Prefix []byte
	Body   []byte
	Packed bool
}

func (r PublishRecord) packedVersion() byte {
	if !r.Packed {
		return 0
	}
	prefix := r.Prefix
	if len(prefix) == 0 {
		prefix = r.Body
	}
	if len(prefix) != 0 && prefix[0] == clusterpayload.SmallPackedEnvelope {
		return smallPackedPublishVersion
	}
	return packedPublishVersion
}

// EncodePublishCommand builds a sessionless publish for one target.
func EncodePublishCommand(queue string, incarnation QueueID, record PublishRecord) ([]byte, error) {
	return EncodeTaggedPublishCommand(queue, incarnation, record, PublishTag{})
}

// EncodeOwnedPublishCommand reserves the proposal key in the final allocation.
// The queue frame is byte-for-byte identical to EncodePublishCommand.
func EncodeOwnedPublishCommand(queue string, incarnation QueueID, record PublishRecord) (*clusterproposal.Owned, error) {
	return EncodeOwnedTaggedPublishCommand(queue, incarnation, record, PublishTag{})
}

// EncodeOwnedTaggedPublishCommand is EncodeOwnedPublishCommand for a channel's enqueuer.
func EncodeOwnedTaggedPublishCommand(queue string, incarnation QueueID, record PublishRecord, tag PublishTag) (*clusterproposal.Owned, error) {
	command := QueueCommand{Kind: PublishMessage, Queue: queue, Incarnation: incarnation, Body: record.Body,
		packedVersion: record.packedVersion(), CommandDedup: dedupFor(tag)}
	frame, err := encodeCommandReserved(command, record.Prefix, clusterproposal.PrefixBytes)
	if err != nil {
		return nil, err
	}
	return clusterproposal.Adopt(frame)
}

// EncodeDeadLetterPublish requires a durable destination. A nonzero move ID
// also completes that destination on a pending transfer in the same shard.
func EncodeDeadLetterPublish(queue string, incarnation QueueID, move uint64, record PublishRecord) ([]byte, error) {
	command := QueueCommand{
		Kind: PublishDeadLetter, Queue: queue, Incarnation: incarnation, DeadLetterMove: move,
		Body: record.Body, packedVersion: record.packedVersion(),
	}
	return encodeCommand(command, record.Prefix)
}

// EncodePublishBatch builds one ordered queue command. Each message is
// preceded by its 32-bit big-endian length in the raw frame body.
func EncodePublishBatch(queue string, incarnation QueueID, bodies [][]byte) ([]byte, error) {
	if len(bodies) > MaxPublishBatchMessages {
		return nil, ErrInvalidCommand
	}
	var records [MaxPublishBatchMessages]PublishRecord
	for i, body := range bodies {
		records[i].Body = body
	}
	return EncodePublishBatchRecords(queue, incarnation, records[:len(bodies)])
}

// EncodePublishBatchRecords writes the same batch format from split records.
func EncodePublishBatchRecords(queue string, incarnation QueueID, records []PublishRecord) ([]byte, error) {
	return EncodeTaggedPublishBatchRecords(queue, incarnation, records, PublishTag{})
}

// EncodeTaggedPublishBatchRecords is EncodePublishBatchRecords for a channel's
// enqueuer: record i carries sequence tag.Seq+i.
func EncodeTaggedPublishBatchRecords(queue string, incarnation QueueID, records []PublishRecord, tag PublishTag) ([]byte, error) {
	return encodePublishBatchRecordsReserved(queue, incarnation, records, tag, 0)
}

func EncodeOwnedPublishBatchRecords(queue string, incarnation QueueID, records []PublishRecord) (*clusterproposal.Owned, error) {
	return EncodeOwnedTaggedPublishBatchRecords(queue, incarnation, records, PublishTag{})
}

func EncodeOwnedTaggedPublishBatchRecords(queue string, incarnation QueueID, records []PublishRecord, tag PublishTag) (*clusterproposal.Owned, error) {
	frame, err := encodePublishBatchRecordsReserved(queue, incarnation, records, tag, clusterproposal.PrefixBytes)
	if err != nil {
		return nil, err
	}
	return clusterproposal.Adopt(frame)
}

func encodePublishBatchRecordsReserved(queue string, incarnation QueueID, records []PublishRecord, tag PublishTag, reserved int) ([]byte, error) {
	if !validQueueName(queue) || len(records) < 2 || len(records) > MaxPublishBatchMessages {
		return nil, ErrInvalidCommand
	}
	if command := (QueueCommand{Kind: PublishBatch, CommandDedup: dedupFor(tag)}); !validPublisherFields(&command) || !validBatchTag(tag, len(records)) {
		return nil, ErrInvalidCommand
	}
	size := 0
	var packedVersion byte
	for _, record := range records {
		if len(record.Prefix) > maxMessageBytes-len(record.Body) {
			return nil, ErrInvalidCommand
		}
		length := len(record.Prefix) + len(record.Body)
		if length > MaxPublishBatchBytes-size-publishBatchLengthBytes {
			return nil, ErrCapacity
		}
		size += publishBatchLengthBytes + length
		packedVersion = max(packedVersion, record.packedVersion())
	}
	command := commandPool.Get().(*QueueCommand)
	*command = QueueCommand{Kind: PublishBatch, Queue: queue, Incarnation: incarnation, CommandDedup: dedupFor(tag)}
	var members [publisherTailBytes]byte
	tail := takePublisherTail(command, members[:0])
	frame, err := encodeFrameHeaderTail(command, tail, size, reserved)
	*command = QueueCommand{}
	commandPool.Put(command)
	if err != nil {
		return nil, err
	}
	if packedVersion != 0 {
		frame[reserved] = packedVersion
	}
	for _, record := range records {
		frame = binary.BigEndian.AppendUint32(frame, uint32(len(record.Prefix)+len(record.Body)))
		frame = append(frame, record.Prefix...)
		frame = append(frame, record.Body...)
	}
	return frame, nil
}

func validPublishBatchCommand(c QueueCommand) bool {
	if !validQueueName(c.Queue) || len(c.Body) > MaxPublishBatchBytes ||
		c.Session != 0 || c.Owner != "" || c.Sequence != 0 || c.Prefetch != 0 || c.Consumer || c.Deadline != 0 ||
		c.Attempt != 0 || c.Settlement != 0 || len(c.Attempts) != 0 || c.IfEmpty || c.IfUnused ||
		c.QueueSpec.Durable || c.QueueSpec.AutoDelete || c.QueueSpec.Exclusive || len(c.QueueSpec.Arguments) != 0 {
		return false
	}
	count := 0
	logicalBatch := 0
	for body := c.Body; len(body) > 0; count++ {
		if count == MaxPublishBatchMessages || len(body) < publishBatchLengthBytes {
			return false
		}
		size := binary.BigEndian.Uint32(body)
		if size > maxMessageBytes || uint64(size) > uint64(len(body)-publishBatchLengthBytes) {
			return false
		}
		end := publishBatchLengthBytes + int(size)
		if c.packedVersion != 0 {
			record := body[publishBatchLengthBytes:end]
			if !c.allowsPackedEnvelope(record) {
				return false
			}
			logical, err := clusterpayload.ValidateEnvelope(record)
			if err != nil || logical > maxMessageBytes || logical > MaxPublishBatchBytes-logicalBatch-publishBatchLengthBytes {
				return false
			}
			logicalBatch += publishBatchLengthBytes + logical
		}
		body = body[end:]
	}
	return count >= 2 && validBatchTag(c.PublisherTag(), count)
}

// depthReplyFloor is the fewest ready messages a publish reply reports. A queue
// holding fewer has no backlog to pace publishers against, and the gateway
// reads a reply without depth as shallow. Skipping the member keeps the reply of
// a drained queue as small as it was, which the publish path measures.
const depthReplyFloor = 2

// withDepth stamps a publish reply with the queue's depth after the publish.
// The depth is reply-only: it is never replicated state, and the gateway uses it
// to pace publishers against consumer drain. A queue under the floor still
// reports while it has dead letters that no destination holds yet.
func (m *Machine) withDepth(q *queueState, reply QueueResponse) QueueResponse {
	deadLettering := m.DeadLettering(q.name)
	if len(q.Ready) >= depthReplyFloor || deadLettering != 0 {
		reply.Queue = QueueInfo{Ready: uint64(len(q.Ready)), Consumers: q.consumers, DeadLettering: deadLettering}
	}
	return reply
}

// withConsumers stamps a dead-letter destination's reply with the queue's
// depth while it has consumers. Like withDepth it is reply-only. The source's
// worker moves dead letters into a consumed queue by reference, which pins
// their source bodies only until those consumers settle them.
func (q *queueState) withConsumers(reply QueueResponse) QueueResponse {
	if q.consumers != 0 {
		reply.Queue = QueueInfo{Ready: uint64(len(q.Ready)), Unacknowledged: q.unacked, Consumers: q.consumers}
	}
	return reply
}

// publishBatch walks the already validated command. A rejection leaves its
// message and the following suffix unattempted. A tagged batch stops at the
// first sequence that is stale or fenced, and counts a stored one as accepted
// without storing it again. A batch whose predecessor is not stored is refused
// whole and marks nothing.
func (m *Machine) publishBatch(q *queueState, body []byte, origin journalBodyOrigin, packed bool, tag PublishTag) QueueResponse {
	var result QueueResponse
	gate := m.beginPublish(tag)
	defer gate.end()
	if !gate.ordered() {
		result.Code = errorsToCode[ErrPublishOrder]
		return result
	}
	for i := 0; len(body) > 0; i++ {
		end := publishBatchLengthBytes + int(binary.BigEndian.Uint32(body))
		switch gate.check(i) {
		case seqStale, seqFenced:
			result.Code = errorsToCode[ErrStaleSequence]
			return result
		case seqStored:
			gate.duplicate()
			result.Count++
			origin.offset += int64(end)
			body = body[end:]
			continue
		}
		messageOrigin := origin
		messageOrigin.offset += publishBatchLengthBytes
		record := body[publishBatchLengthBytes:end]
		logical := 0
		if packed {
			// DecodeCommand already validated each envelope in this batch.
			logical, _ = clusterpayload.EnvelopeSize(record)
		}
		published := m.publish(q, record, messageOrigin, logical)
		if published.storageErr != nil {
			return published
		}
		if published.Code != "" {
			result.Code = published.Code
			return result
		}
		gate.stored(i)
		result.Count++
		origin.offset += int64(end)
		body = body[end:]
	}
	return result
}
