package clusterqueue

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"maps"
	"slices"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/protocol"
)

// discardTransientMessages runs only after a standalone broker process has
// stopped. All consumer leases belonged to that process. Pending dead-letter
// transfers are already settled and retain their own durability guarantee.
func (m *Machine) discardTransientMessages() QueueResponse {
	var discarded uint64
	var checksumScratch *[64 << 10]byte
	for _, name := range m.queueNames() {
		q := m.state.Queues[name]
		for _, id := range slices.Sorted(maps.Keys(q.Sessions)) {
			m.release(q, id, q.Sessions[id], releaseFlagsAll)
		}

		var discard []bool
		i := 0
		check := func(message messageState) error {
			transient, err := message.transientOnRestart()
			if err != nil {
				return err
			}
			if transient {
				if message.Body == nil {
					if checksumScratch == nil {
						checksumScratch = new([64 << 10]byte)
					}
					if err := message.cold.verifyRestartHeader(checksumScratch[:]); err != nil {
						return err
					}
				}
				if discard == nil {
					discard = make([]bool, q.readyLen())
				}
				discard[i] = true
			}
			i++
			return nil
		}
		for _, message := range q.Ready {
			if err := check(message); err != nil {
				return QueueResponse{storageErr: err}
			}
		}
		if err := q.tail.each(check); err != nil {
			return QueueResponse{storageErr: err}
		}
		if discard == nil {
			continue
		}
		drop := func(message messageState) {
			discarded++
			if size := message.logicalBodySize(); size > 0 {
				q.readyBytes -= uint64(size)
			}
			q.deleteExpiration(message.ID)
			m.removeBody(message)
		}
		// Head then tail: drops reach the outbox in ID order, whatever the split.
		kept := q.Ready[:0]
		for i, message := range q.Ready {
			if discard[i] {
				drop(message)
			} else {
				kept = append(kept, message)
			}
		}
		if q.tail.n != 0 {
			q.tail.filter(discard[len(q.Ready):], drop)
		}
		clear(q.Ready[len(kept):])
		if len(kept) == 0 {
			kept = nil
			if q.tail.n != 0 {
				kept = q.refillHead(make([]messageState, 0, q.tail.pending()))
			}
		}
		q.Ready = kept
	}
	return QueueResponse{Count: discarded}
}

// transientOnRestart inspects AMQP property metadata without loading
// message bodies. Discard candidates are verified against the journal CRC.
func (m messageState) transientOnRestart() (bool, error) {
	const basicHeaderSize = 14
	var prefix [7]byte
	size := int64(m.bodySize())
	if size < int64(len(prefix)+basicHeaderSize) {
		return false, nil
	}
	if err := m.readEnvelopePrefix(prefix[:], 0); err != nil {
		return false, err
	}
	if prefix[0] != clusterpayload.RawEnvelope && !clusterpayload.IsPackedEnvelope(prefix[0]) && prefix[0] != clusterpayload.BorrowedEnvelope {
		return false, nil
	}
	offset := int64(len(prefix)) + int64(prefix[1]) + int64(prefix[2])
	end := offset + int64(binary.BigEndian.Uint32(prefix[3:]))
	if end > size || end < offset+basicHeaderSize {
		return false, nil
	}

	var fixed [basicHeaderSize]byte
	if err := m.readEnvelopePrefix(fixed[:], offset); err != nil {
		return false, err
	}
	// The first two words are basic class (60) and weight (zero).
	flags := binary.BigEndian.Uint16(fixed[12:])
	if binary.BigEndian.Uint32(fixed[:4]) != 60<<16 || flags&1 != 0 {
		return false, nil
	}
	return m.transientDeliveryMode(flags, offset+int64(len(fixed)), end)
}

func (m messageState) transientDeliveryMode(flags uint16, offset, end int64) (bool, error) {
	if flags&protocol.FlagDeliveryMode == 0 {
		return true, nil
	}
	var mode [1]byte
	for _, flag := range []uint16{protocol.FlagContentType, protocol.FlagContentEncoding} {
		if flags&flag != 0 {
			if offset >= end {
				return false, nil
			}
			if err := m.readEnvelopePrefix(mode[:], offset); err != nil {
				return false, err
			}
			offset += 1 + int64(mode[0])
		}
	}
	if flags&protocol.FlagHeaders != 0 {
		var length [4]byte
		if end-offset < int64(len(length)) {
			return false, nil
		}
		if err := m.readEnvelopePrefix(length[:], offset); err != nil {
			return false, err
		}
		offset += int64(len(length)) + int64(binary.BigEndian.Uint32(length[:]))
	}
	if offset >= end {
		return false, nil
	}
	if err := m.readEnvelopePrefix(mode[:], offset); err != nil {
		return false, err
	}
	return mode[0] <= 1, nil
}

// readEnvelopePrefix addresses the stored envelope without expanding packed
// payloads or materializing a journal body. Callers bound reads to bodySize.
func (m messageState) readEnvelopePrefix(dst []byte, off int64) error {
	if m.Body != nil {
		copy(dst, m.Body[off:])
		return nil
	}
	body := m.cold
	if sp := body.splice; sp != nil {
		prefixSize := int64(len(sp.prefix))
		if off < prefixSize {
			copied := copy(dst, sp.prefix[off:])
			dst, off = dst[copied:], off+int64(copied)
		}
		if len(dst) == 0 {
			return nil
		}
		return body.readAt(dst, body.offset+int64(sp.rawSkip)+off-prefixSize)
	}
	if head := body.head; head != nil {
		// A dictionary header holds the entire AMQP property payload.
		if off+int64(len(dst)) > int64(head.size) {
			return io.ErrUnexpectedEOF
		}
		n, err := head.reader.ReadAt(dst, head.offset+off)
		if n == len(dst) {
			return nil
		}
		if err != nil {
			return err
		}
		return io.ErrUnexpectedEOF
	}
	return body.readAt(dst, body.offset+off)
}

// verifyRestartHeader guards against discarding a persistent message because
// of altered metadata in an on-disk record referenced by a snapshot. A
// dictionary header has its own CRC. Otherwise verify the backing record in
// chunks without allocating or decompressing the message body.
func (b *journalBody) verifyRestartHeader(scratch []byte) error {
	if b.head != nil {
		return b.head.read(scratch[:b.head.size])
	}
	var crc uint32
	for offset, size := 0, b.rawLen(); offset < size; {
		chunk := scratch[:min(len(scratch), size-offset)]
		if err := b.readAt(chunk, b.offset+int64(offset)); err != nil {
			return err
		}
		crc = crc32.Update(crc, journalBodyChecksum, chunk)
		offset += len(chunk)
	}
	if crc != b.checksum {
		return errors.New("journal queue body checksum mismatch during standalone recovery")
	}
	return nil
}
