package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestIO8SnapshotSizeAndTime logs the size and encode time of a 1M-message state. It runs only
// with IO8_SNAPSHOT_SIZE=1, as a before and after measurement of the header codec.
func TestIO8SnapshotSizeAndTime(t *testing.T) {
	if os.Getenv("IO8_SNAPSHOT_SIZE") == "" {
		t.Skip("set IO8_SNAPSHOT_SIZE=1 to measure")
	}
	const messages, sessions, enqueuers = 1_000_000, 2000, 4000
	m, session := claimBatchFixture(t, 4)
	incarnation := session.Incarnation
	wire := publishWire(t, bytes.Repeat([]byte{0x42}, 256))
	var counters spanCounters
	span := int64(len(wire)) * messages
	for i := range messages {
		reply, err := m.ApplyJournaled(wire, false, counters.source(wire, 0, span, int64(i)*int64(len(wire))))
		require.NoError(t, err)
		require.Nil(t, reply)
	}
	for id := SessionID(2); id <= sessions; id++ {
		open := session
		open.Kind, open.Session, open.Owner, open.Prefetch, open.Consumer, open.Deadline = OpenQueueSession, id, "reader", 4, true, 10
		require.NoError(t, apply(t, m, open).Err())
		claim := open
		claim.Kind, claim.Sequence = ClaimMessage, 1
		require.NoError(t, apply(t, m, claim).Err())
	}
	for n := uint64(1); n <= enqueuers; n++ {
		require.NoError(t, applyTagged(t, m, incarnation, tagOf(n, 1, 1), 1).Err())
	}
	for run := range 3 {
		encode := m.CaptureRefSnapshotWithPrefix()
		start := time.Now()
		state, refs, err := encode()
		took := time.Since(start)
		require.NoError(t, err)
		hdrLen, _ := binary.Uvarint(state[1:])
		t.Logf("run %d: snapshot %d bytes, header %d bytes, %d refs, encode %v", run, len(state), hdrLen, len(refs), took)
	}
}
