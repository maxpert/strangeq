//go:build !arm64

package clusterraft

import "hash/crc32"

// journalCRC32CUpdate is crc32.Update(crc, journalChecksum, p). Off arm64 the
// stdlib is already the fast path (amd64 splits large inputs in three).
func journalCRC32CUpdate(crc uint32, p []byte) uint32 {
	return crc32.Update(crc, journalChecksum, p)
}
