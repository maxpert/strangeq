//go:build !darwin && !linux

package clusterraft

import "os"

func syncJournalFile(file *os.File) error {
	probeJournalSync()
	return file.Sync()
}
