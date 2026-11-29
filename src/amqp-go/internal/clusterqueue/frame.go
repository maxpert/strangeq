package clusterqueue

import (
	"encoding/binary"

	"github.com/tinylib/msgp/msgp"
)

// A queue frame is an 11-byte prefix, a msgp map of metadata, then the raw body:
//
//	0  tag      frameTag for commands and replies
//	1  kind     QueueCommandKind, or a kind* frame kind below
//	2  flags    flagPacked, flagSmallPacked, flagAutoAssign, flagHeaderDict; bits 4-7 zero
//	3  metaLen  u32 BE
//	7  bodyLen  u32 BE
//
// Bodies keep their own binary layouts. 11+metaLen+bodyLen always equals the frame length.
const (
	frameTag    = 0x05
	framePrefix = 11
	maxFrame    = 128 << 20

	flagPacked      = 1 << 0
	flagSmallPacked = 1 << 1
	flagAutoAssign  = 1 << 2
	flagHeaderDict  = 1 << 3
	flagMask        = flagPacked | flagSmallPacked | flagAutoAssign | flagHeaderDict

	kindReply               = 0xC0
	kindAssignmentRequest   = 0xC1
	kindAssignmentPage      = 0xC2
	kindDeadLetterPage      = 0xC3
	kindBorrowedBodyRequest = 0xC4
	kindBorrowedBodyReply   = 0xC5
	kindBorrowReleasePage   = 0xC6

	// metaScratchBytes is the stack buffer the encoders marshal metadata into. msgp sizes its
	// buffer by Msgsize, an upper bound, so a command whose bound is larger spills to the heap.
	metaScratchBytes = 2048

	metaCapSmall = 64 << 10
	// metaCapPlan covers the kinds that carry dead-letter plan names, bounded by maxDeadLetterPlanBytes.
	metaCapPlan = maxDeadLetterPlanBytes + metaCapSmall
	// maxQueueInfoMeta bounds one QueueInfo in a ListQueues reply: a 1 KiB name, 4 KiB of
	// arguments, a dead-letter policy and the numeric members.
	maxQueueInfoMeta = 6 << 10
	metaCapReply     = maxQueueInfoList*maxQueueInfoMeta + metaCapSmall
	// maxBorrowReleaseMeta bounds one BorrowRelease in a release page: a 1 KiB queue name and the
	// three numeric members.
	maxBorrowReleaseMeta = 1<<10 + 128
	metaCapRelease       = MaxClearBorrowReleases*maxBorrowReleaseMeta + metaCapSmall
)

// metaCap is the longest metadata a frame of this kind may carry, taken from what its validator
// admits. It also bounds the recursion of msgp's Skip over unknown keys.
func metaCap(kind byte) int {
	switch kind {
	case byte(UpdateDeadLetter), byte(UpdateDeadLetterBatch), kindDeadLetterPage:
		return metaCapPlan
	case kindReply:
		return metaCapReply
	case kindBorrowReleasePage:
		return metaCapRelease
	}
	return metaCapSmall
}

// appendFrame allocates the whole frame once: reserved bytes, the prefix, meta and room for
// bodySize more. It returns len = reserved+framePrefix+len(meta), and the caller appends exactly
// bodySize bytes, so len == cap at the end.
func appendFrame(tag, kind, flags byte, meta []byte, bodySize, reserved int) ([]byte, error) {
	if len(meta) > metaCap(kind) || bodySize > maxFrame-framePrefix-len(meta) {
		return nil, ErrCapacity
	}
	out := make([]byte, reserved+framePrefix+len(meta), reserved+framePrefix+len(meta)+bodySize)
	frame := out[reserved:]
	frame[0], frame[1], frame[2] = tag, kind, flags
	binary.BigEndian.PutUint32(frame[3:7], uint32(len(meta)))
	binary.BigEndian.PutUint32(frame[7:11], uint32(bodySize))
	copy(frame[framePrefix:], meta)
	return out, nil
}

// parseFrame splits a frame of the given tag. The body is nil when bodyLen is 0 and borrows data
// otherwise.
func parseFrame(data []byte, tag byte) (kind, flags byte, meta, body []byte, err error) {
	if len(data) < framePrefix || len(data) > maxFrame || data[0] != tag || data[2]&^flagMask != 0 {
		return 0, 0, nil, nil, ErrInvalidCommand
	}
	kind, flags = data[1], data[2]
	metaLen := uint64(binary.BigEndian.Uint32(data[3:7]))
	bodyLen := uint64(binary.BigEndian.Uint32(data[7:11]))
	if metaLen > uint64(metaCap(kind)) || framePrefix+metaLen+bodyLen != uint64(len(data)) {
		return 0, 0, nil, nil, ErrInvalidCommand
	}
	end := framePrefix + int(metaLen)
	if bodyLen != 0 {
		body = data[end:]
	}
	return kind, flags, data[framePrefix:end], body, nil
}

// decodeMeta decodes meta into a zero target and refuses leftover bytes.
func decodeMeta(meta []byte, into msgp.Unmarshaler) error {
	rest, err := into.UnmarshalMsg(meta)
	if err != nil || len(rest) != 0 {
		return ErrInvalidCommand
	}
	return nil
}

// replyFrame is commandFrame for a reply: kindReply with no flags.
func replyFrame(r *QueueResponse, bodySize int) ([]byte, error) {
	var scratch [metaScratchBytes]byte
	meta, err := r.MarshalMsg(scratch[:0])
	if err != nil {
		return nil, err
	}
	return appendFrame(frameTag, kindReply, 0, meta, bodySize, 0)
}

// decodeReply fills r, which it zeroes first, and returns the reply body.
func decodeReply(data []byte, r *QueueResponse) ([]byte, error) {
	*r = QueueResponse{}
	kind, flags, meta, body, err := parseFrame(data, frameTag)
	if err != nil || kind != kindReply || flags != 0 {
		return nil, ErrInvalidCommand
	}
	if rest, err := r.UnmarshalMsg(meta); err != nil || len(rest) != 0 {
		return nil, ErrInvalidCommand
	}
	return body, nil
}
