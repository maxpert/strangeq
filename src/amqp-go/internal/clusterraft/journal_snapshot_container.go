package clusterraft

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"slices"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

const journalSnapshotContainerMagic = "SQSNAP03"

const (
	journalSnapshotContainerVersion = 1
	// magic, version, configIndex, pinsLen, stateLen, refCount, refsLen, headerCRC
	journalSnapshotHeaderSize  = 8 + 4 + 8 + 8 + 8 + 4 + 8 + 4
	journalSnapshotTrailerSize = 4
)

type journalSnapshotContainer struct {
	configIndex uint64
	state       []byte
	refs        []clusterproposal.BodyRef
}

func isJournalSnapshotContainer(data []byte) bool {
	return len(data) >= len(journalSnapshotContainerMagic) &&
		string(data[:len(journalSnapshotContainerMagic)]) == journalSnapshotContainerMagic
}

// derivePins returns the sorted, deduplicated spans of the refs and, for each
// extent that holds ref bytes, how many live bytes it holds. extentBase maps a
// journal offset to the base of its extent; nil omits the extent summary.
func (c journalSnapshotContainer) derivePins(extentBase func(int64) int64) journalPinSet {
	var pins journalPinSet
	live := make(map[int64]uint64)
	for _, ref := range c.refs {
		pins.spans = append(pins.spans, journalRetirementRange{start: ref.SpanStart, end: ref.SpanEnd})
		if extentBase != nil {
			live[extentBase(ref.SpanStart+int64(ref.Offset))] += uint64(ref.Size)
		}
	}
	slices.SortFunc(pins.spans, func(a, b journalRetirementRange) int {
		if a.start != b.start {
			return cmpInt64(a.start, b.start)
		}
		return cmpInt64(a.end, b.end)
	})
	pins.spans = slices.Compact(pins.spans)
	for base, bytes := range live {
		pins.extents = append(pins.extents, journalPinExtent{base: base, liveBytes: bytes})
	}
	slices.SortFunc(pins.extents, func(a, b journalPinExtent) int { return cmpInt64(a.base, b.base) })
	return pins
}

func cmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func appendJournalPins(dst []byte, pins journalPinSet) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(pins.spans)))
	var prev int64
	for _, span := range pins.spans {
		dst = binary.AppendVarint(dst, span.start-prev)
		dst = binary.AppendUvarint(dst, uint64(span.end-span.start))
		prev = span.start
	}
	dst = binary.AppendUvarint(dst, uint64(len(pins.extents)))
	prev = 0
	for _, extent := range pins.extents {
		dst = binary.AppendVarint(dst, extent.base-prev)
		dst = binary.AppendUvarint(dst, extent.liveBytes)
		prev = extent.base
	}
	return dst
}

func corruptContainer(format string, args ...any) error {
	return fmt.Errorf("%w: snapshot container "+format, append([]any{errJournalCorrupt}, args...)...)
}

func decodeJournalPins(src []byte) (journalPinSet, error) {
	var pins journalPinSet
	at := 0
	uvarint := func() (uint64, bool) {
		v, n := binary.Uvarint(src[at:])
		if n <= 0 {
			return 0, false
		}
		at += n
		return v, true
	}
	varint := func() (int64, bool) {
		v, n := binary.Varint(src[at:])
		if n <= 0 {
			return 0, false
		}
		at += n
		return v, true
	}
	const maxOffset = 1 << 62
	count, ok := uvarint()
	if !ok || count > uint64(len(src)) {
		return journalPinSet{}, corruptContainer("pins truncated")
	}
	var prev int64
	for range count {
		delta, ok1 := varint()
		length, ok2 := uvarint()
		if !ok1 || !ok2 || delta < 0 || delta > maxOffset || length == 0 || length > maxOffset {
			return journalPinSet{}, corruptContainer("invalid pin span")
		}
		start := prev + delta
		if start < 0 || start > maxOffset {
			return journalPinSet{}, corruptContainer("invalid pin span")
		}
		span := journalRetirementRange{start: start, end: start + int64(length)}
		if n := len(pins.spans); n != 0 && pins.spans[n-1].start == span.start && pins.spans[n-1].end >= span.end {
			return journalPinSet{}, corruptContainer("unsorted pin spans")
		}
		pins.spans = append(pins.spans, span)
		prev = start
	}
	count, ok = uvarint()
	if !ok || count > uint64(len(src)) {
		return journalPinSet{}, corruptContainer("pin extents truncated")
	}
	prev = 0
	for range count {
		delta, ok1 := varint()
		live, ok2 := uvarint()
		base := prev + delta
		if !ok1 || !ok2 || base < 0 || base > maxOffset || (len(pins.extents) != 0 && delta <= 0) {
			return journalPinSet{}, corruptContainer("invalid pin extent")
		}
		pins.extents = append(pins.extents, journalPinExtent{base: base, liveBytes: live})
		prev = base
	}
	if at != len(src) {
		return journalPinSet{}, corruptContainer("trailing pin bytes")
	}
	return pins, nil
}

func encodeJournalSnapshotContainer(c journalSnapshotContainer, extentBase func(int64) int64) ([]byte, journalPinSet, error) {
	pins := c.derivePins(extentBase)
	pinBytes := appendJournalPins(nil, pins)
	refBytes := clusterproposal.AppendBodyRefs(nil, c.refs)
	total := int64(journalSnapshotHeaderSize) + int64(len(pinBytes)) + int64(len(c.state)) + int64(len(refBytes)) + journalSnapshotTrailerSize
	if total > maxJournalFrameBytes {
		return nil, journalPinSet{}, fmt.Errorf("snapshot container of %d bytes: %w", total, errJournalTooLarge)
	}
	out := make([]byte, 0, total)
	out = append(out, journalSnapshotContainerMagic...)
	out = binary.BigEndian.AppendUint32(out, journalSnapshotContainerVersion)
	out = binary.BigEndian.AppendUint64(out, c.configIndex)
	out = binary.BigEndian.AppendUint64(out, uint64(len(pinBytes)))
	out = binary.BigEndian.AppendUint64(out, uint64(len(c.state)))
	out = binary.BigEndian.AppendUint32(out, uint32(len(c.refs)))
	out = binary.BigEndian.AppendUint64(out, uint64(len(refBytes)))
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(out, journalChecksum))
	out = append(out, pinBytes...)
	out = append(out, c.state...)
	out = append(out, refBytes...)
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(out, journalChecksum))
	return out, pins, nil
}

type journalSnapshotHeader struct {
	configIndex                uint64
	pinsLen, stateLen, refsLen uint64
	refCount                   uint32
}

// parseJournalSnapshotHeader validates the fixed header and, given the total
// blob size, that its section lengths account for every byte.
func parseJournalSnapshotHeader(head []byte, size int64) (journalSnapshotHeader, error) {
	if len(head) < journalSnapshotHeaderSize || !isJournalSnapshotContainer(head) {
		return journalSnapshotHeader{}, corruptContainer("bad magic")
	}
	if binary.BigEndian.Uint32(head[journalSnapshotHeaderSize-4:]) != crc32.Checksum(head[:journalSnapshotHeaderSize-4], journalChecksum) {
		return journalSnapshotHeader{}, corruptContainer("bad header checksum")
	}
	if binary.BigEndian.Uint32(head[8:]) != journalSnapshotContainerVersion {
		return journalSnapshotHeader{}, corruptContainer("unsupported version %d", binary.BigEndian.Uint32(head[8:]))
	}
	h := journalSnapshotHeader{
		configIndex: binary.BigEndian.Uint64(head[12:]),
		pinsLen:     binary.BigEndian.Uint64(head[20:]),
		stateLen:    binary.BigEndian.Uint64(head[28:]),
		refCount:    binary.BigEndian.Uint32(head[36:]),
		refsLen:     binary.BigEndian.Uint64(head[40:]),
	}
	const limit = maxJournalFrameBytes
	if h.pinsLen > limit || h.stateLen > limit || h.refsLen > limit ||
		int64(journalSnapshotHeaderSize+journalSnapshotTrailerSize)+int64(h.pinsLen+h.stateLen+h.refsLen) != size {
		return journalSnapshotHeader{}, corruptContainer("section lengths do not match size %d", size)
	}
	return h, nil
}

func decodeJournalSnapshotContainer(data []byte) (journalSnapshotContainer, journalPinSet, error) {
	if !isJournalSnapshotContainer(data) {
		return journalSnapshotContainer{}, journalPinSet{}, corruptContainer("bad magic")
	}
	if len(data) < journalSnapshotHeaderSize+journalSnapshotTrailerSize {
		return journalSnapshotContainer{}, journalPinSet{}, corruptContainer("truncated")
	}
	h, err := parseJournalSnapshotHeader(data, int64(len(data)))
	if err != nil {
		return journalSnapshotContainer{}, journalPinSet{}, err
	}
	body := data[:len(data)-journalSnapshotTrailerSize]
	if binary.BigEndian.Uint32(data[len(body):]) != crc32.Checksum(body, journalChecksum) {
		return journalSnapshotContainer{}, journalPinSet{}, corruptContainer("bad checksum")
	}
	at := uint64(journalSnapshotHeaderSize)
	pins, err := decodeJournalPins(data[at : at+h.pinsLen])
	if err != nil {
		return journalSnapshotContainer{}, journalPinSet{}, err
	}
	at += h.pinsLen
	state := data[at : at+h.stateLen]
	at += h.stateLen
	refs, used, err := clusterproposal.DecodeBodyRefs(data[at:at+h.refsLen], int(h.refCount))
	if err != nil || uint64(used) != h.refsLen {
		return journalSnapshotContainer{}, journalPinSet{}, corruptContainer("invalid body refs")
	}
	c := journalSnapshotContainer{configIndex: h.configIndex, state: state, refs: refs}
	if !slices.Equal(c.derivePins(nil).spans, pins.spans) {
		return journalSnapshotContainer{}, journalPinSet{}, corruptContainer("pins do not match refs")
	}
	return c, pins, nil
}

// readJournalSnapshotPins preads only the header and the pins section; the
// whole-blob checksum is verified when the snapshot is read for restore.
func readJournalSnapshotPins(path string, ref journalSnapshotRef) (journalPinSet, error) {
	file, err := os.Open(path)
	if err != nil {
		return journalPinSet{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return journalPinSet{}, err
	}
	if !info.Mode().IsRegular() || info.Size() != int64(ref.size) || info.Size() < journalSnapshotHeaderSize+journalSnapshotTrailerSize {
		return journalPinSet{}, corruptContainer("wrong size or type for %s", ref.name)
	}
	head := make([]byte, journalSnapshotHeaderSize)
	if _, err := file.ReadAt(head, 0); err != nil {
		return journalPinSet{}, err
	}
	h, err := parseJournalSnapshotHeader(head, info.Size())
	if err != nil {
		return journalPinSet{}, err
	}
	pinBytes := make([]byte, h.pinsLen)
	if _, err := file.ReadAt(pinBytes, journalSnapshotHeaderSize); err != nil {
		return journalPinSet{}, err
	}
	return decodeJournalPins(pinBytes)
}
