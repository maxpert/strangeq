//go:build !darwin && !linux

package clusterraft

import (
	"errors"
	"os"
)

const journalPunchAlign = 4096

var errJournalPunchUnsupported = errors.New("journal hole punching unsupported")

func punchJournalFile(*os.File, int64, int64) error { return errJournalPunchUnsupported }

// journalAllocatedBytes has no block count to read here, so it reports the
// file length, which is what the quota charged before hole punching existed.
func journalAllocatedBytes(f *os.File) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func syncPunchedFile(f *os.File) error { return f.Sync() }
