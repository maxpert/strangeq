package clusterproposal

import (
	"encoding/binary"
	"errors"
	"math"
)

// BodyRef locates one body in the local journal. It is never replicated and
// never affects replicated outcomes.
type BodyRef struct {
	SpanStart, SpanEnd int64  // retirement span owning the bytes (the lease key)
	Offset, Size, CRC  uint32 // Offset is relative to SpanStart; CRC is CRC-32C
}

const MaxBodyRefs = 1 << 26

var ErrInvalidBodyRefs = errors.New("invalid body refs")

// Each ref is encoded against the previous one: span start and span length as
// zigzag deltas, and the offset as a zigzag delta from the previous ref's end
// (offset+size) within the same span, else from zero. Consecutive bodies in one
// span therefore cost about 9 bytes.
func AppendBodyRefs(dst []byte, refs []BodyRef) []byte {
	var prevStart, prevLength, prevNext int64
	for _, r := range refs {
		length := r.SpanEnd - r.SpanStart
		if r.SpanStart != prevStart || length != prevLength {
			prevNext = 0
		}
		dst = binary.AppendVarint(dst, r.SpanStart-prevStart)
		dst = binary.AppendVarint(dst, length-prevLength)
		dst = binary.AppendVarint(dst, int64(r.Offset)-prevNext)
		dst = binary.AppendUvarint(dst, uint64(r.Size))
		dst = binary.LittleEndian.AppendUint32(dst, r.CRC)
		prevStart, prevLength, prevNext = r.SpanStart, length, int64(r.Offset)+int64(r.Size)
	}
	return dst
}

// DecodeBodyRefs returns count refs and the number of bytes consumed.
func DecodeBodyRefs(src []byte, count int) ([]BodyRef, int, error) {
	if count < 0 || count > MaxBodyRefs {
		return nil, 0, ErrInvalidBodyRefs
	}
	refs := make([]BodyRef, 0, min(count, len(src)/7))
	var prevStart, prevLength, prevNext int64
	at := 0
	varint := func() (int64, bool) {
		v, n := binary.Varint(src[at:])
		if n <= 0 {
			return 0, false
		}
		at += n
		return v, true
	}
	for range count {
		startDelta, ok1 := varint()
		lengthDelta, ok2 := varint()
		offsetDelta, ok3 := varint()
		size, n := binary.Uvarint(src[at:])
		if !ok1 || !ok2 || !ok3 || n <= 0 {
			return nil, 0, ErrInvalidBodyRefs
		}
		at += n
		// prevStart and prevLength are never negative, so none of these bounds overflow.
		if len(src)-at < 4 || startDelta < -prevStart || startDelta > math.MaxInt64-prevStart {
			return nil, 0, ErrInvalidBodyRefs
		}
		start := prevStart + startDelta
		if lengthDelta <= -prevLength || lengthDelta > math.MaxInt64-start-prevLength {
			return nil, 0, ErrInvalidBodyRefs
		}
		length := prevLength + lengthDelta
		if start != prevStart || length != prevLength {
			prevNext = 0
		}
		if offsetDelta > 1<<33 || offsetDelta < -(1<<33) {
			return nil, 0, ErrInvalidBodyRefs
		}
		offset := prevNext + offsetDelta
		if size == 0 || size > math.MaxUint32 || offset < 0 || offset > math.MaxUint32 ||
			offset+int64(size) > length {
			return nil, 0, ErrInvalidBodyRefs
		}
		refs = append(refs, BodyRef{
			SpanStart: start, SpanEnd: start + length,
			Offset: uint32(offset), Size: uint32(size), CRC: binary.LittleEndian.Uint32(src[at:]),
		})
		at += 4
		prevStart, prevLength, prevNext = start, length, offset+int64(size)
	}
	return refs, at, nil
}
