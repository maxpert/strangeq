package clusterraft

import (
	"hash/crc32"
	"math/bits"

	"golang.org/x/sys/cpu"
)

// The stdlib runs arm64 Castagnoli as one latency-bound CRC32CX chain (amd64
// already splits in three). Large inputs here use three interleaved chains
// over fixed-size blocks, combined exactly as hash/crc32's amd64
// updateCastagnoli does: with non-inverted CRCs,
//
//	CRC(I, ABC) = CRC(CRC(CRC(I, A), O) xor CRC(0, B), O) xor CRC(0, C)
//
// where O is k zero bytes. CRC(x, O) is linear in x, so it is four 256-entry
// table lookups for a fixed k. The result equals crc32.Update bit for bit.
const (
	journalCRCLongBlock  = 4096
	journalCRCShortBlock = 256
)

// journalCastagnoli3Way steps 16 bytes per chain: a block size that is not a
// multiple of 16 is a compile error here, not a hang in the assembly.
const _ uint = -(journalCRCLongBlock%16 | journalCRCShortBlock%16)

//go:noescape
func journalCastagnoliUpdate(crc uint32, p []byte) uint32

//go:noescape
func journalCastagnoli3Way(crc uint32, p []byte, k int) (retA, retB, retC uint32)

type journalCRCShiftTable [4][256]uint32

var (
	journalCRC3WayAvailable                   = cpu.ARM64.HasCRC32
	journalCRCShiftLong, journalCRCShiftShort = newJournalCRCShiftTables()
)

// Without CRC32 every input takes crc32.Update, so no table is built.
func newJournalCRCShiftTables() (long, short *journalCRCShiftTable) {
	if !journalCRC3WayAvailable {
		return nil, nil
	}
	return newJournalCRCShiftTable(journalCRCLongBlock), newJournalCRCShiftTable(journalCRCShortBlock)
}

// newJournalCRCShiftTable maps a non-inverted CRC x to CRC(x, k zero bytes).
func newJournalCRCShiftTable(k int) *journalCRCShiftTable {
	zeros := make([]byte, k)
	var basis [32]uint32
	for bit := range basis {
		basis[bit] = ^crc32.Update(^(uint32(1) << bit), journalChecksum, zeros)
	}
	table := new(journalCRCShiftTable)
	for b := range table {
		for i := 1; i < 256; i++ {
			table[b][i] = table[b][i&(i-1)] ^ basis[8*b+bits.TrailingZeros(uint(i))]
		}
	}
	return table
}

func (t *journalCRCShiftTable) shift(crc uint32) uint32 {
	return t[3][crc>>24] ^ t[2][(crc>>16)&0xff] ^ t[1][(crc>>8)&0xff] ^ t[0][crc&0xff]
}

// journalCRC32CUpdate is crc32.Update(crc, journalChecksum, p). Short inputs
// call the single-chain assembly directly, skipping the stdlib's dispatch, so
// they cost no more than crc32.Update.
func journalCRC32CUpdate(crc uint32, p []byte) uint32 {
	if !journalCRC3WayAvailable {
		return crc32.Update(crc, journalChecksum, p)
	}
	crc = ^crc
	for len(p) >= 3*journalCRCLongBlock {
		a, b, c := journalCastagnoli3Way(crc, p, journalCRCLongBlock)
		crc = journalCRCShiftLong.shift(journalCRCShiftLong.shift(a)^b) ^ c
		p = p[3*journalCRCLongBlock:]
	}
	for len(p) >= 3*journalCRCShortBlock {
		a, b, c := journalCastagnoli3Way(crc, p, journalCRCShortBlock)
		crc = journalCRCShiftShort.shift(journalCRCShiftShort.shift(a)^b) ^ c
		p = p[3*journalCRCShortBlock:]
	}
	return ^journalCastagnoliUpdate(crc, p)
}
