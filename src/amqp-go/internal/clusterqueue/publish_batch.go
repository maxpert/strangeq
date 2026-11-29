package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

const (
	MaxPublishBatchMessages = 64
	MaxPublishBatchBytes    = 1 << 20
	publishBatchLengthBytes = 4
)

// A batch with flagHeaderDict starts with a dictionary: u8 n (1..maxDictEntries), then n entries of
// u16 length and one raw envelope header. Each record's length word then carries the dictionary
// index in its top 7 bits: 0 is a whole envelope, k says the record stores only what follows
// entry k-1.
const (
	maxDictEntries = 16
	minDictHeader  = 7
	maxDictHeader  = 4096
	dictIndexShift = 25
	dictSizeMask   = 1<<dictIndexShift - 1
)

const _ = uint(dictSizeMask - maxMessageBytes)

// dictPlan is the dictionary an encoder chose for one batch: the headers worth storing once and,
// for each record, the entry it uses (0 for none).
type dictPlan struct {
	n       int
	headers [maxDictEntries][]byte
	index   [MaxPublishBatchMessages]uint8
}

// headable reports whether the record may store only its body after a dictionary header.
func (r PublishRecord) headable() bool {
	return !r.Packed && len(r.Body) >= 1 && len(r.Prefix) >= minDictHeader && len(r.Prefix) <= maxDictHeader &&
		len(r.Prefix)+len(r.Body) < minJournalBodyBytes && clusterpayload.RawHeaderLen(r.Prefix) == len(r.Prefix)
}

// plan keeps each header that at least two records share, up to maxDictEntries distinct candidates
// in first-seen order. n stays 0 when nothing repeats.
func (p *dictPlan) plan(records []PublishRecord) {
	var candidates [maxDictEntries][]byte
	var uses [maxDictEntries]int
	var candidate [MaxPublishBatchMessages]int8
	found := 0
	for i, record := range records {
		candidate[i] = -1
		if !record.headable() {
			continue
		}
		for j := range found {
			if bytes.Equal(candidates[j], record.Prefix) {
				candidate[i] = int8(j)
				break
			}
		}
		if candidate[i] < 0 && found < maxDictEntries {
			candidates[found], candidate[i] = record.Prefix, int8(found)
			found++
		}
		if candidate[i] >= 0 {
			uses[candidate[i]]++
		}
	}
	var entry [maxDictEntries]uint8
	for j := range found {
		if uses[j] >= 2 {
			p.headers[p.n] = candidates[j]
			p.n++
			entry[j] = uint8(p.n)
		}
	}
	for i := range records {
		if candidate[i] >= 0 {
			p.index[i] = entry[candidate[i]]
		}
	}
}

// size is the body bytes the dictionary section and every record take.
func (p *dictPlan) size(records []PublishRecord) int {
	size := 1
	for _, header := range p.headers[:p.n] {
		size += 2 + len(header)
	}
	for i, record := range records {
		size += publishBatchLengthBytes + len(record.Body)
		if p.index[i] == 0 {
			size += len(record.Prefix)
		}
	}
	return size
}

// batchDict is a validated dictionary section. Only a headed batch makes one, so a plain batch
// never pays for its arrays.
type batchDict struct {
	n       int
	section []byte
	// start and size place each header in section.
	start, size [maxDictEntries]uint16
	// at is the command offset of section's first byte, the way journalBodyOrigin.offset counts.
	at int64
	// shared holds the journal head of each entry once a record of this apply uses it.
	shared [maxDictEntries]*journalHead
}

// header adds in int: the last of 16 headers of 4094 B or more ends past 65,535, though its start
// (at most 61,473) still fits a uint16. parseBatchDict checked every entry against the section.
func (d *batchDict) header(i int) []byte {
	start := int(d.start[i])
	return d.section[start : start+int(d.size[i])]
}

// word splits a record's length word into its dictionary index and stored size. Without a
// dictionary the whole word is the size.
func (d *batchDict) word(w uint32) (index int, size uint32) {
	if d == nil {
		return 0, w
	}
	return int(w >> dictIndexShift), w & dictSizeMask
}

// parseBatchDict reads the dictionary section at the start of body and returns the records after
// it. The result is by value: a method that stored body in its receiver would leak the whole
// command to the heap in every caller.
func parseBatchDict(body []byte) (d batchDict, rest []byte, ok bool) {
	if len(body) < 1 || body[0] < 1 || body[0] > maxDictEntries {
		return d, nil, false
	}
	n, at := int(body[0]), 1
	for i := range n {
		if len(body)-at < 2 {
			return d, nil, false
		}
		size := int(binary.BigEndian.Uint16(body[at:]))
		at += 2
		if size < minDictHeader || size > maxDictHeader || size > len(body)-at ||
			clusterpayload.RawHeaderLen(body[at:at+size]) != size {
			return d, nil, false
		}
		d.start[i], d.size[i] = uint16(at), uint16(size)
		at += size
	}
	d.n, d.section = n, body[:at]
	return d, body[at:], true
}

// PublishRecord holds the two parts of a single message body. The encoder
// copies both into the final command without assembling an intermediate body.
type PublishRecord struct {
	Prefix          []byte
	Body            []byte
	Packed          bool
	ExpiresAtUnixMS int64
	NowUnixNS       int64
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
		return flagSmallPacked
	}
	return flagPacked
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

func publishTTLFor(exp int64, batch []int64) *PublishTTL {
	if exp == 0 && len(batch) == 0 {
		return nil
	}
	return &PublishTTL{ExpiresAtUnixMS: exp, BatchExpiresAtUnixMS: batch}
}

// EncodeOwnedTaggedPublishCommand is EncodeOwnedPublishCommand for a channel's enqueuer.
func EncodeOwnedTaggedPublishCommand(queue string, incarnation QueueID, record PublishRecord, tag PublishTag) (*clusterproposal.Owned, error) {
	command := QueueCommand{Kind: PublishMessage, Queue: queue, Incarnation: incarnation, Body: record.Body,
		packedVersion: record.packedVersion(), CommandDedup: dedupFor(tag),
		NowUnixNS: record.NowUnixNS, PublishTTL: publishTTLFor(record.ExpiresAtUnixMS, nil)}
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
	var flags byte
	var nowUnixNS int64
	hasExpiry := false
	for _, record := range records {
		if record.NowUnixNS < 0 || record.ExpiresAtUnixMS < 0 {
			return nil, ErrInvalidCommand
		}
		if record.NowUnixNS > nowUnixNS {
			nowUnixNS = record.NowUnixNS
		}
		if record.ExpiresAtUnixMS != 0 {
			hasExpiry = true
		}
		if len(record.Prefix) > maxMessageBytes-len(record.Body) {
			return nil, ErrInvalidCommand
		}
		length := len(record.Prefix) + len(record.Body)
		if length > MaxPublishBatchBytes-size-publishBatchLengthBytes {
			return nil, ErrCapacity
		}
		size += publishBatchLengthBytes + length
		flags = max(flags, record.packedVersion())
	}
	var batchExpires []int64
	if hasExpiry {
		batchExpires = make([]int64, len(records))
		for i, record := range records {
			batchExpires[i] = record.ExpiresAtUnixMS
		}
	}
	var dict dictPlan
	if flags == 0 {
		if dict.plan(records); dict.n != 0 {
			size, flags = dict.size(records), flagHeaderDict
		}
	}
	command := QueueCommand{
		Kind: PublishBatch, Queue: queue, Incarnation: incarnation, CommandDedup: dedupFor(tag),
		NowUnixNS: nowUnixNS, PublishTTL: publishTTLFor(0, batchExpires),
	}
	frame, err := commandFrame(&command, flags, size, reserved)
	if err != nil {
		return nil, err
	}
	if dict.n != 0 {
		frame = append(frame, byte(dict.n))
		for _, header := range dict.headers[:dict.n] {
			frame = binary.BigEndian.AppendUint16(frame, uint16(len(header)))
			frame = append(frame, header...)
		}
	}
	for i, record := range records {
		if index := dict.index[i]; index != 0 {
			frame = binary.BigEndian.AppendUint32(frame, uint32(index)<<dictIndexShift|uint32(len(record.Body)))
			frame = append(frame, record.Body...)
			continue
		}
		frame = binary.BigEndian.AppendUint32(frame, uint32(len(record.Prefix)+len(record.Body)))
		frame = append(frame, record.Prefix...)
		frame = append(frame, record.Body...)
	}
	return frame, nil
}

func validPublishBatchCommand(c QueueCommand) bool {
	if !validQueueName(c.Queue) || len(c.Body) > MaxPublishBatchBytes ||
		c.Session != 0 || c.Owner != "" || c.Sequence != 0 || c.Prefetch != 0 || c.Consumer || c.Deadline != 0 ||
		c.Attempt != 0 || c.Settlement != 0 || len(c.Attempts) != 0 || c.IfEmpty || c.IfUnused || !c.QueueSpec.IsZero() {
		return false
	}
	count := 0
	logicalBatch := 0
	body := c.Body
	var dict *batchDict
	if c.headerDict {
		parsed, rest, ok := parseBatchDict(body)
		if !ok {
			return false
		}
		body, dict = rest, &parsed
	}
	for ; len(body) > 0; count++ {
		if count == MaxPublishBatchMessages || len(body) < publishBatchLengthBytes {
			return false
		}
		index, size := dict.word(binary.BigEndian.Uint32(body))
		if size > maxMessageBytes || uint64(size) > uint64(len(body)-publishBatchLengthBytes) || dict != nil && index > dict.n {
			return false
		}
		end := publishBatchLengthBytes + int(size)
		if dict != nil {
			logical := int(size)
			if index != 0 {
				logical += int(dict.size[index-1])
				if size == 0 || logical >= minJournalBodyBytes {
					return false
				}
			}
			if logical > MaxPublishBatchBytes-logicalBatch-publishBatchLengthBytes {
				return false
			}
			logicalBatch += publishBatchLengthBytes + logical
		}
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
	if batchExpires := c.batchExpiresAtUnixMS(); len(batchExpires) != 0 {
		if len(batchExpires) != count {
			return false
		}
		for _, exp := range batchExpires {
			if exp < 0 {
				return false
			}
		}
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
func clampMillisToNanos(ms int64) int64 {
	if ms > math.MaxInt64/1_000_000 {
		return math.MaxInt64
	}
	return ms * 1_000_000
}

func (m *Machine) publishBatch(q *queueState, body []byte, origin journalBodyOrigin, packed, headerDict bool, tag PublishTag, nowUnixNS int64, batchExpires []int64) QueueResponse {
	if nowUnixNS == 0 && tag.T > 0 {
		nowUnixNS = clampMillisToNanos(tag.T)
	}
	var result QueueResponse
	gate := m.beginPublish(tag)
	defer gate.end()
	if !gate.ordered() {
		result.Code = errorsToCode[ErrPublishOrder]
		return result
	}
	var dict *batchDict
	if headerDict {
		// DecodeCommand already validated the section.
		parsed, rest, _ := parseBatchDict(body)
		parsed.at = origin.offset
		origin.offset += int64(len(body) - len(rest))
		body, dict = rest, &parsed
		m.stats.noteDictBatch()
	}
	for i := 0; len(body) > 0; i++ {
		index, size := dict.word(binary.BigEndian.Uint32(body))
		end := publishBatchLengthBytes + int(size)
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
		var msgExpiresAtMS int64
		if i < len(batchExpires) {
			msgExpiresAtMS = batchExpires[i]
		}
		messageOrigin := origin
		messageOrigin.offset += publishBatchLengthBytes
		record := body[publishBatchLengthBytes:end]
		if index != 0 {
			published := m.publishHeaded(q, record, messageOrigin, dict, index-1, nowUnixNS, msgExpiresAtMS)
			if published.storageErr != nil {
				return published
			}
			if published.Code != "" {
				result.Code = published.Code
				return result
			}
			gate.stored(i)
			m.stats.noteDictHeaded()
			result.Count++
			origin.offset += int64(end)
			body = body[end:]
			continue
		}
		logical := 0
		if packed {
			// DecodeCommand already validated each envelope in this batch.
			logical, _ = clusterpayload.EnvelopeSize(record)
		}
		published := m.publishAt(q, record, messageOrigin, logical, deadLetterPublishCredit{}, nowUnixNS, msgExpiresAtMS)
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

// publishHeaded stores a record that holds only what follows dictionary entry entry. The message
// is the whole envelope: its size, admission and accounting are those of the plain record.
func (m *Machine) publishHeaded(q *queueState, rest []byte, origin journalBodyOrigin, dict *batchDict, entry int, nowUnixNS, msgExpiresAtMS int64) QueueResponse {
	size := int(dict.size[entry]) + len(rest)
	return m.publishBuild(q, rest, origin, dict, entry, size, 0, size, deadLetterPublishCredit{}, nowUnixNS, msgExpiresAtMS)
}
