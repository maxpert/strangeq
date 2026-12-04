package clusterraft

import (
	"path/filepath"
	"sync"
	"testing"
	"unsafe"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// TestJournalBacklogBytesPerMessageAtOneMessagePerSpan pins what the journal retains for a ready
// backlog when every message is its own Raft entry, the shape of a publisher at a moderate rate with
// no consumer. Each body holds its own span, and the store coalesces neighboring spans into counted
// held ranges, which the checkpoint's pins mirror, so the journal's cost per message is a fraction
// of one range and one pin span. The test counts those records in the store and charges each its
// size, so the number is the product's own and not a heap sample.
// What the queue keeps per message is gated by clusterqueue's TestReadyBacklogBytesPerMessage.
func TestJournalBacklogBytesPerMessageAtOneMessagePerSpan(t *testing.T) {
	const (
		messages = 4096
		// gate is a ratchet: today a 1 KiB publish takes about 1/15 of a 24 B held range and of a
		// 24 B pin span, 3.2 B, and the gate is that plus about 10%, so a record that grows or stops
		// coalescing trips it. stepSixTarget is where the step-6 work must bring the
		// journal and the queue together; the queue's share is clusterqueue's onePerSpanStepSixTarget.
		gate          = 3.5
		stepSixTarget = 48
	)
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, journalServingExtentBytes, 8<<30, nil,
		journalSegmentHooks{processRoots: true, processBootID: "backlog-memory"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	machine := &clusterqueue.Machine{}
	const groupID = 11
	group := openTestJournalGroup(t, node, Config{ID: 1, GroupID: groupID, Dir: filepath.Join(dir, "group"), Peers: []uint64{1},
		Machine: machine, TickInterval: -1, ProcessDurability: true, DeferJournalCommit: true})
	require.NoError(t, group.Campaign(t.Context()))
	declare, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "q",
		QueueSpec: clusterqueue.QueueSpec{Durable: true}})
	require.NoError(t, err)
	reply, err := group.Propose(t.Context(), declare)
	require.NoError(t, err)
	declared, err := clusterqueue.DecodeResponse(reply)
	require.NoError(t, err)
	require.NoError(t, declared.Err())
	first := group.Status().Applied

	const writers = 64
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			body := make([]byte, 1024)
			for i := w; i < messages; i += writers {
				body[0], body[1] = byte(i), byte(i>>8)
				raw, err := clusterqueue.EncodePublishCommand("q", declared.Queue.Incarnation, clusterqueue.PublishRecord{Body: body})
				if err == nil {
					_, err = group.Propose(t.Context(), raw)
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	require.False(t, t.Failed())
	// The checkpoint has finished: its pins are registered and nothing is in flight.
	require.NoError(t, group.Snapshot(t.Context()))
	require.Equal(t, first+messages, group.Status().Applied, "every message is its own Raft entry, so its own span")

	store := node.pinStore()
	store.mu.RLock()
	var refs uint64
	var ranges, pinSpans int
	for _, groups := range store.retainedByExtent {
		for id, set := range groups {
			require.Equal(t, uint64(groupID), id)
			ranges += len(set.ranges)
			for _, r := range set.ranges {
				refs += uint64(r.refs)
			}
		}
	}
	for owner, set := range store.pins {
		if owner.group == groupID {
			pinSpans += len(set.spans)
		}
	}
	store.mu.RUnlock()
	require.Equal(t, uint64(messages), refs, "each message holds its own span once")

	retained := ranges*int(unsafe.Sizeof(journalHeldRange{})) + pinSpans*int(unsafe.Sizeof(journalRetirementRange{}))
	perMessage := float64(retained) / messages
	t.Logf("%.2f journal bytes per ready message at one message per span (%d held ranges, %d pin spans)", perMessage, ranges, pinSpans)
	require.LessOrEqual(t, perMessage, gate, "a backlog of single-message spans must stay compact (step-6 target %d B with the queue)", stepSixTarget)
}
