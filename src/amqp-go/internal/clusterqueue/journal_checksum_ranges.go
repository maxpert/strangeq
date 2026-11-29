package clusterqueue

import (
	"encoding/binary"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

// JournalBodyCRCRanges is a stateless layout resolver for already encoded
// commands. DecodeCommand is the canonical validator, including batch bounds.
// Packed envelopes and tiny bodies deliberately retain the original CRC path.
func (*Machine) JournalBodyCRCRanges(data []byte) []clusterproposal.BodyRange {
	if len(data) < clusterproposal.MinBodyChecksumBytes || !isCommandFrame(data) || data[2]&(flagPacked|flagSmallPacked) != 0 {
		return nil
	}
	c, err := DecodeCommand(data)
	if err != nil || c.packedFlags() != 0 {
		return nil
	}
	offset := len(data) - len(c.Body)
	switch c.Kind {
	case PublishMessage:
		if len(c.Body) < clusterproposal.MinBodyChecksumBytes {
			return nil
		}
		return []clusterproposal.BodyRange{{Offset: uint32(offset), Length: uint32(len(c.Body))}}
	case PublishBatch:
		// DecodeCommand already used validPublishBatchCommand; use the same frame
		// length constant and slices as publishBatch, with no payload decoding/copy.
		var ranges []clusterproposal.BodyRange
		body := c.Body
		var dict *batchDict
		if c.isHeaderDict() {
			// The dictionary section holds only headers, which carry no body range. A headed
			// record is under minJournalBodyBytes in full, so it gets none either.
			parsed, rest, _ := parseBatchDict(body)
			offset += len(body) - len(rest)
			body, dict = rest, &parsed
		}
		for len(body) > 0 {
			_, word := dict.word(binary.BigEndian.Uint32(body))
			size := int(word)
			end := publishBatchLengthBytes + size
			if size >= clusterproposal.MinBodyChecksumBytes {
				ranges = append(ranges, clusterproposal.BodyRange{Offset: uint32(offset + publishBatchLengthBytes), Length: uint32(size)})
			}
			offset += end
			body = body[end:]
		}
		return ranges
	default:
		return nil
	}
}
