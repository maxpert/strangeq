package clusterpayload

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// BorrowedEnvelope is the kind byte of a dead letter whose body stays at the
// custodian shard. The record is the new content header plus a fixed trailer
// naming the stored message to read the body from.
const BorrowedEnvelope = 4

const (
	minBorrowedHeaderProps = 14
	// custodian, deadLetter, skip, storedSize, storedCRC, storedKind
	borrowedTrailerFixed = 8 + 8 + 4 + 4 + 4 + 1
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var errBorrowed = errors.New("invalid borrowed envelope")

// BorrowRef locates a stored message at its custodian. StoredCRC covers
// stored[Skip:].
type BorrowRef struct {
	Custodian, DeadLetter uint64
	Skip, StoredSize      uint32
	StoredCRC             uint32
	StoredKind            byte
	Queue                 string
}

// headerLen returns the exact length of a leading ex/rk/content-header block
// (byte 0 is not inspected), or false when b is too short or declares a
// content header under 14 bytes.
func headerLen(b []byte) (int, bool) {
	if len(b) < 7 {
		return 0, false
	}
	n := 7 + uint64(b[1]) + uint64(b[2])
	props := uint64(binary.BigEndian.Uint32(b[3:7]))
	if props < minBorrowedHeaderProps || n+props > uint64(len(b)) {
		return 0, false
	}
	return int(n + props), true
}

func validBorrowRef(ref BorrowRef, maxStored int) bool {
	return ref.Custodian != 0 && ref.DeadLetter != 0 &&
		ref.Skip >= 7 && ref.Skip <= ref.StoredSize && uint64(ref.StoredSize) <= uint64(max(maxStored, 0)) &&
		ref.StoredKind >= RawEnvelope && ref.StoredKind <= SmallPackedEnvelope &&
		len(ref.Queue) >= 1 && len(ref.Queue) <= 255
}

// AppendBorrowedEnvelope appends the envelope for header (the new ex/rk/content
// header, which must parse exactly) and ref to dst. Byte 0 of the output is
// BorrowedEnvelope whatever header[0] holds; header is not modified.
func AppendBorrowedEnvelope(dst, header []byte, ref BorrowRef, maxStored int) ([]byte, error) {
	if n, ok := headerLen(header); !ok || n != len(header) || !validBorrowRef(ref, maxStored) {
		return nil, errBorrowed
	}
	start := len(dst)
	dst = append(dst, header...)
	dst[start] = BorrowedEnvelope
	dst = binary.BigEndian.AppendUint64(dst, ref.Custodian)
	dst = binary.BigEndian.AppendUint64(dst, ref.DeadLetter)
	dst = binary.BigEndian.AppendUint32(dst, ref.Skip)
	dst = binary.BigEndian.AppendUint32(dst, ref.StoredSize)
	dst = binary.BigEndian.AppendUint32(dst, ref.StoredCRC)
	dst = append(dst, ref.StoredKind)
	dst = append(dst, ref.Queue...)
	return append(dst, byte(len(ref.Queue))), nil
}

// ParseBorrowedEnvelope validates env and returns its header (a sub-slice of
// env, byte 0 = BorrowedEnvelope) and the stored-message reference.
func ParseBorrowedEnvelope(env []byte, maxStored int) (header []byte, ref BorrowRef, err error) {
	if len(env) == 0 || env[0] != BorrowedEnvelope {
		return nil, BorrowRef{}, errBorrowed
	}
	n, ok := headerLen(env)
	if !ok {
		return nil, BorrowRef{}, errBorrowed
	}
	t := env[n:]
	if len(t) < borrowedTrailerFixed+2 {
		return nil, BorrowRef{}, errBorrowed
	}
	qlen := int(t[len(t)-1])
	if qlen < 1 || len(t) != borrowedTrailerFixed+qlen+1 {
		return nil, BorrowRef{}, errBorrowed
	}
	ref = BorrowRef{
		Custodian:  binary.BigEndian.Uint64(t[0:8]),
		DeadLetter: binary.BigEndian.Uint64(t[8:16]),
		Skip:       binary.BigEndian.Uint32(t[16:20]),
		StoredSize: binary.BigEndian.Uint32(t[20:24]),
		StoredCRC:  binary.BigEndian.Uint32(t[24:28]),
		StoredKind: t[28],
		Queue:      string(t[borrowedTrailerFixed : borrowedTrailerFixed+qlen]),
	}
	if !validBorrowRef(ref, maxStored) {
		return nil, BorrowRef{}, errBorrowed
	}
	return env[:n], ref, nil
}

// ResolveBorrowed checks stored against env's reference and returns a fresh
// envelope made of env's header and stored[skip:], with byte 0 = the stored
// kind. packed reports a compressed body.
func ResolveBorrowed(env, stored []byte, maxStored int) (envelope []byte, packed bool, err error) {
	header, ref, err := ParseBorrowedEnvelope(env, maxStored)
	if err != nil {
		return nil, false, err
	}
	if len(stored) != int(ref.StoredSize) || stored[0] != ref.StoredKind {
		return nil, false, errBorrowed
	}
	if n, ok := headerLen(stored); !ok || n != int(ref.Skip) {
		return nil, false, errBorrowed
	}
	tail := stored[ref.Skip:]
	if crc32.Checksum(tail, castagnoli) != ref.StoredCRC {
		return nil, false, errBorrowed
	}
	out := make([]byte, 0, len(header)+len(tail))
	out = append(out, header...)
	out = append(out, tail...)
	out[0] = ref.StoredKind
	return out, ref.StoredKind != RawEnvelope, nil
}
