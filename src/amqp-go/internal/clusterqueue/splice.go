package clusterqueue

import (
	"errors"
	"hash/crc32"
)

// A dead-letter move by reference stores a new envelope header and shares the
// source's journal record for everything after it. The message then delivers
// prefix ‖ raw[rawSkip:rawSize], the same bytes a copy would have stored.
//
// messageState.Spliced is the replicated length of prefix. It is zero for every
// message that was not moved by reference. journalBody.size stays the delivered
// size, so every size computation sees what the copy path would produce, while
// the checksum and ref stay those of the raw record.
type journalSplice struct {
	prefix  []byte
	rawSkip int
	rawSize int
}

// rawLen is the size of the journal record behind b.
func (b *journalBody) rawLen() int {
	if b.splice != nil {
		return b.splice.rawSize
	}
	return b.stored()
}

// shareSpliced returns a new body that delivers prefix followed by b's
// delivered bytes from skip on. b is never changed: captures and other
// messages share it. The new body owns a journal hold of its own on b's span and one reference on b's hot entry.
//
// A headed b has no header in its journal record: the caller checked that skip is exactly the
// head, so the spliced body is prefix followed by the whole record, and it drops the head.
func (b *journalBody) shareSpliced(skip int, prefix []byte, s *machineState) *journalBody {
	var oldPrefix []byte
	var oldSkip int
	if b.splice != nil {
		oldPrefix, oldSkip = b.splice.prefix, b.splice.rawSkip
	}
	next := *b
	if b.head != nil {
		skip, next.head = 0, nil
	}
	next.assignmentDigest = nil
	next.hotPayload, next.hotStart = nil, 0
	sp := &journalSplice{rawSize: b.rawLen()}
	if skip <= len(oldPrefix) {
		sp.prefix = make([]byte, len(prefix)+len(oldPrefix)-skip)
		copy(sp.prefix, prefix)
		copy(sp.prefix[len(prefix):], oldPrefix[skip:])
		sp.rawSkip = oldSkip
	} else {
		sp.prefix = make([]byte, len(prefix))
		copy(sp.prefix, prefix)
		sp.rawSkip = oldSkip + skip - len(oldPrefix)
	}
	next.splice = sp
	next.size = len(sp.prefix) + sp.rawSize - sp.rawSkip
	if b.held {
		next.held = s.shareHold(b.ref.SpanStart, b.ref.SpanEnd)
	}
	b.hotPayloads.share(b, &next)
	return &next
}

// spliced builds the message a dead-letter move stores: m's envelope from skip
// on, preceded by prefix. It starts from an empty message so nothing of m's
// local state, such as an inline copy of the old envelope, can leak into it.
// Every byte it keeps is a fresh allocation, because prefix may alias a
// borrowed command buffer.
func (m messageState) spliced(id MessageID, skip int, prefix []byte, s *machineState) messageState {
	stored := m.bodySize() - skip + len(prefix)
	moved := messageState{ID: id, Spliced: uint32(len(prefix) + max(0, int(m.Spliced)-skip))}
	if m.LogicalSize != 0 {
		moved.LogicalSize = m.LogicalSize - skip + len(prefix)
	}
	if m.cold == nil {
		moved.Body = splicedBody(prefix, m.Body, skip)
		return moved
	}
	moved.cold = m.cold.shareSpliced(skip, prefix, s)
	if m.inline && s != nil && s.inlineBytes+uint64(stored) <= maxInlineBodyBytes {
		moved.Body, moved.inline = splicedBody(prefix, m.Body, skip), true
		s.inlineBytes += uint64(stored)
	}
	return moved
}

func splicedBody(prefix, body []byte, skip int) []byte {
	out := make([]byte, len(prefix)+len(body)-skip)
	copy(out, prefix)
	copy(out[len(prefix):], body[skip:])
	return out
}

// readSpliced fills dst with prefix ‖ raw[rawSkip:] and checks the CRC of the
// whole raw record. When the prefix covers the skipped bytes (p >= rawSkip) the
// record is read once into place. Otherwise the part before the surviving tail
// is read into scratch first, so the checksum still covers every raw byte.
func (b *journalBody) readSpliced(dst []byte) error {
	sp := b.splice
	p := len(sp.prefix)
	if len(dst) != b.size {
		return errors.New("read journal queue body: wrong buffer size")
	}
	var sum uint32
	if p >= sp.rawSkip {
		raw := dst[p-sp.rawSkip : p-sp.rawSkip+sp.rawSize]
		if err := b.readAt(raw, b.offset); err != nil {
			return err
		}
		sum = crc32.Checksum(raw, journalBodyChecksum)
	} else {
		head := make([]byte, sp.rawSkip-p)
		if err := b.readAt(head, b.offset); err != nil {
			return err
		}
		if err := b.readAt(dst, b.offset+int64(len(head))); err != nil {
			return err
		}
		sum = crc32.Update(crc32.Checksum(head, journalBodyChecksum), journalBodyChecksum, dst)
	}
	if sum != b.checksum {
		return errors.New("journal queue body checksum mismatch")
	}
	copy(dst, sp.prefix)
	return nil
}
