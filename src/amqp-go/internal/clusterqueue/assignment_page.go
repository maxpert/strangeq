package clusterqueue

import "encoding/binary"

const assignmentRequestTag = 0xa7
const MaxAssignmentRequestBytes = 8 << 10
const MaxSettlementAssignmentPageBytes = 64 << 10

// AssignmentDepth is the backlog a page reports besides its deliveries: the
// queue's ready messages, and its dead letters that no destination holds yet.
type AssignmentDepth struct {
	Ready, DeadLettering uint64
}

func (r AssignmentRequest) valid() bool {
	return validQueueName(r.Queue) && r.Incarnation != 0 && r.Session != 0 &&
		r.Owner != "" && len(r.Owner) <= 128 && r.Limit != 0 && r.Limit <= MaxClaimBatchMessages &&
		r.Bytes != 0 && r.Bytes <= MaxClaimBatchBytes
}

func IsAssignmentRequest(data []byte) bool {
	return len(data) != 0 && data[0] == assignmentRequestTag
}

func EncodeAssignmentRequest(request AssignmentRequest) ([]byte, error) {
	if !request.valid() {
		return nil, ErrInvalidCommand
	}
	var scratch [metaScratchBytes]byte
	meta, err := request.MarshalMsg(scratch[:0])
	if err != nil {
		return nil, err
	}
	return appendFrame(assignmentRequestTag, kindAssignmentRequest, 0, meta, 0, nil)
}

func DecodeAssignmentRequest(data []byte) (AssignmentRequest, error) {
	if !IsAssignmentRequest(data) || len(data) > MaxAssignmentRequestBytes {
		return AssignmentRequest{}, ErrInvalidCommand
	}
	kind, flags, meta, body, err := parseFrame(data, assignmentRequestTag)
	if err != nil || kind != kindAssignmentRequest || flags != 0 || len(body) != 0 {
		return AssignmentRequest{}, ErrInvalidCommand
	}
	var request AssignmentRequest
	if rest, err := request.UnmarshalMsg(meta); err != nil || len(rest) != 0 || !request.valid() {
		return AssignmentRequest{}, ErrInvalidCommand
	}
	return request, nil
}

// CaptureAssignmentPage captures immutable delivery bodies while the caller
// serializes machine access and holds the journal reader through encoding.
func (m *Machine) CaptureAssignmentPage(request AssignmentRequest) (func() ([]byte, error), int, error) {
	if !request.valid() {
		return nil, 0, ErrInvalidCommand
	}
	deliveries, header := m.captureAssignmentDeliveries(request)
	encode, size, err := captureInlineAssignmentPage(deliveries, header, m.state.stats.deliveryReads())
	for _, delivery := range deliveries {
		if delivery.readsJournal() {
			// Even a small cold body is read when the page is encoded, so the
			// caller must encode off its lock, as ApplyJournaledReply does.
			size = max(size, minDeferredReplyBytes)
			break
		}
	}
	return encode, size, err
}

func (m *Machine) captureSettlementAssignment(c QueueCommand, queue *queueState, after AttemptID, reply *QueueResponse) {
	if len(queue.Ready) == 0 {
		return
	}
	request := AssignmentRequest{
		Queue: c.Queue, Incarnation: c.Incarnation, Session: c.Session, Owner: c.Owner,
		After: after, Limit: MaxClaimBatchMessages, Bytes: MaxSettlementAssignmentPageBytes,
	}
	deliveries, header := m.captureAssignmentDeliveries(request)
	if len(deliveries) == 0 {
		return
	}
	for _, delivery := range deliveries {
		// Only bodies that are cold on every replica skip the page. A small
		// body is cold only past the local inline budget, so it is read here.
		if delivery.cold != nil && delivery.cold.size >= minJournalBodyBytes {
			return
		}
	}
	encode, size, err := captureInlineAssignmentPage(deliveries, header, m.state.stats.deliveryReads())
	if err == nil && size < MaxSettlementAssignmentPageBytes {
		reply.AssignmentAfter = &after
		reply.assignmentPageEncode = encode
		reply.assignmentPageBytes = size
	}
}

func (m *Machine) captureAssignmentDeliveries(request AssignmentRequest) ([]Delivery, assignmentPageHeader) {
	command := QueueCommand{
		Queue: request.Queue, Incarnation: request.Incarnation, Session: request.Session, Owner: request.Owner,
		ClaimLimit: request.Limit, ClaimBytes: request.Bytes,
	}
	deliveries, through, err := m.ReadAssignments(command, request.After)
	header := assignmentPageHeader{Through: through, Count: uint32(len(deliveries)), Code: errorsToCode[err]}
	if err == nil {
		header.Ready = m.readyCount(request.Queue)
		header.DeadLettering = m.DeadLettering(request.Queue)
	}
	return deliveries, header
}

// readyCount is the depth of a queue that a read has just resolved.
func (m *Machine) readyCount(queue string) uint64 {
	if q := m.state.Queues[queue]; q != nil {
		return uint64(q.readyLen())
	}
	return 0
}

func captureInlineAssignmentPage(deliveries []Delivery, header assignmentPageHeader, st *readStats) (func() ([]byte, error), int, error) {
	size := len(deliveries) * claimBatchRecordBytes
	for _, delivery := range deliveries {
		size += delivery.bodySize()
	}
	return func() ([]byte, error) {
		page, encodeErr := assignmentPageFrame(frameTag, header, size)
		if encodeErr != nil {
			return nil, encodeErr
		}
		plan := coldReadPlan{st: st}
		for _, delivery := range deliveries {
			page = delivery.appendPlannedRecord(page, &plan)
		}
		if encodeErr = plan.fill(page); encodeErr != nil {
			return nil, encodeErr
		}
		return page, nil
	}, size, nil
}

// AssignmentReady observes the session watermark without materializing bodies.
func (m *Machine) AssignmentReady(request AssignmentRequest) (bool, error) {
	if !request.valid() {
		return false, ErrInvalidCommand
	}
	queue, session, err := m.registeredSession(request.Queue, request.Incarnation, request.Session, request.Owner)
	if err != nil {
		return false, err
	}
	if request.After > session.AssignedThrough {
		return false, ErrUnknownAttempt
	}
	return request.After < session.AssignedThrough || assignmentsExhausted(queue, session), nil
}

// assignmentPageFrame starts an inline or replica page of the given tag: the prefix and metadata,
// with room for bodySize more.
func assignmentPageFrame(tag byte, header assignmentPageHeader, bodySize int) ([]byte, error) {
	var scratch [metaScratchBytes]byte
	meta, err := header.MarshalMsg(scratch[:0])
	if err != nil {
		return nil, err
	}
	return appendFrame(tag, kindAssignmentPage, 0, meta, bodySize, nil)
}

func decodeAssignmentPageHeader(data []byte, tag byte) (assignmentPageHeader, []byte, error) {
	kind, flags, meta, body, err := parseFrame(data, tag)
	if err != nil || kind != kindAssignmentPage || flags != 0 {
		return assignmentPageHeader{}, nil, ErrInvalidCommand
	}
	var header assignmentPageHeader
	if rest, err := header.UnmarshalMsg(meta); err != nil || len(rest) != 0 {
		return assignmentPageHeader{}, nil, ErrInvalidCommand
	}
	return header, body, nil
}

func DecodeAssignmentPage(data []byte, request AssignmentRequest) ([]Delivery, AttemptID, error) {
	deliveries, through, _, err := DecodeAssignmentPageReady(data, request)
	return deliveries, through, err
}

// DecodeAssignmentPageReady also returns the queue depth the page reports.
func DecodeAssignmentPageReady(data []byte, request AssignmentRequest) ([]Delivery, AttemptID, AssignmentDepth, error) {
	if !request.valid() {
		return nil, request.After, AssignmentDepth{}, ErrInvalidCommand
	}
	page, body, err := decodeAssignmentPageHeader(data, frameTag)
	if err != nil || page.Through < request.After || page.Count > request.Limit ||
		page.Ready > maxIndexedMessages || page.Code != "" && (page.Count != 0 || page.Through != request.After) {
		return nil, request.After, AssignmentDepth{}, ErrInvalidCommand
	}
	payloadBytes := len(body) - int(page.Count)*claimBatchRecordBytes
	if payloadBytes < 0 || payloadBytes > maxMessageBytes || page.Count > 1 && payloadBytes > int(request.Bytes) {
		return nil, request.After, AssignmentDepth{}, ErrInvalidCommand
	}
	deliveries := make([]Delivery, 0, page.Count)
	previous := request.After
	logicalBytes := 0
	for range page.Count {
		if len(body) < claimBatchRecordBytes {
			return nil, request.After, AssignmentDepth{}, ErrInvalidCommand
		}
		id := MessageID(binary.BigEndian.Uint64(body[:8]))
		attempt := AttemptID(binary.BigEndian.Uint64(body[8:16]))
		flags := body[16]
		size := binary.BigEndian.Uint32(body[17:claimBatchRecordBytes])
		if id == 0 || attempt <= previous || attempt > page.Through || flags & ^byte(deliveryRedelivered|deliveryPacked) != 0 ||
			uint64(size) > uint64(len(body)-claimBatchRecordBytes) {
			return nil, request.After, AssignmentDepth{}, ErrInvalidCommand
		}
		end := claimBatchRecordBytes + int(size)
		delivery := Delivery{
			MessageID: id, Attempt: attempt, Redelivered: flags&deliveryRedelivered != 0,
			Packed: flags&deliveryPacked != 0, Body: body[claimBatchRecordBytes:end],
		}
		logical, valid := delivery.logicalWireSize()
		logicalBytes += logical
		if !valid || logicalBytes > maxMessageBytes || page.Count > 1 && logicalBytes > int(request.Bytes) {
			return nil, request.After, AssignmentDepth{}, ErrInvalidCommand
		}
		deliveries = append(deliveries, delivery)
		body = body[end:]
		previous = attempt
	}
	if len(body) != 0 {
		return nil, request.After, AssignmentDepth{}, ErrInvalidCommand
	}
	return deliveries, page.Through, AssignmentDepth{Ready: page.Ready, DeadLettering: page.DeadLettering}, (QueueResponse{Code: page.Code}).Err()
}
