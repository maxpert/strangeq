package clusterraft

import (
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// TestJournalBacklogBytesPerMessageAtOneMessagePerSpan pins the live heap a ready message costs when
// every message is its own Raft entry, the shape of a publisher at a moderate rate with no consumer.
// It runs through a real journal, so it counts what the journal keeps per retained span as well as
// what the queue keeps per message.
func TestJournalBacklogBytesPerMessageAtOneMessagePerSpan(t *testing.T) {
	const (
		head     = 16384 // the queue's head depth before publishes go to the compact tail
		measured = 24576
		// gate is a ratchet: the 94.8 B the journal-span holds reach today plus about 10%, so a
		// regression still trips it. stepSixTarget is where the step-6 work must bring it down to.
		gate          = 104
		stepSixTarget = 48
	)
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, journalServingExtentBytes, 8<<30, nil,
		journalSegmentHooks{processRoots: true, processBootID: "backlog-memory"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	machine := &clusterqueue.Machine{}
	group := openTestJournalGroup(t, node, Config{ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1},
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
	publish := func(n int) {
		const writers = 64
		var wg sync.WaitGroup
		for w := range writers {
			wg.Go(func() {
				body := make([]byte, 1024)
				for i := w; i < n; i += writers {
					body[0], body[1], body[2] = byte(i), byte(i>>8), byte(i>>16)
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
	}
	// Each sample follows a checkpoint that has finished: the log is compacted and the checkpoint's
	// pins cover every message, and no capture, encode or pin derivation is in flight to land in
	// one sample and not the other.
	live := func() uint64 {
		require.NoError(t, group.Snapshot(t.Context()))
		var s runtime.MemStats
		runtime.GC()
		runtime.GC()
		runtime.ReadMemStats(&s)
		return s.HeapAlloc
	}
	publish(head)
	before := live()
	publish(measured)
	perMessage := float64(int64(live())-int64(before)) / measured
	described, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: "q",
		Incarnation: declared.Queue.Incarnation})
	require.NoError(t, err)
	reply, err = group.Propose(t.Context(), described)
	require.NoError(t, err)
	queue, err := clusterqueue.DecodeResponse(reply)
	require.NoError(t, err)
	require.Equal(t, uint64(head+measured), queue.Queue.Ready)
	t.Logf("%.1f heap bytes per ready message at one message per journal span", perMessage)
	require.LessOrEqual(t, perMessage, float64(gate), "a backlog of single-message spans must stay compact (step-6 target %d)", stepSixTarget)
}
