package clusterraft

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The property test is only a guard of the assembly if this host runs it.
func TestJournalCRC32CArm64RunsThreeWayPath(t *testing.T) {
	require.True(t, journalCRC3WayAvailable, "arm64 host without CRC32: the 3-way assembly is untested here")
}
