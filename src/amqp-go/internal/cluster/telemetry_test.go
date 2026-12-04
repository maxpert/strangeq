package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// statsMachine reports a fixed set of queue counters, as a shard machine that
// applied commands would.
type statsMachine struct {
	testMachine
	queue clusterqueue.QueueStats
}

func (m *statsMachine) QueueStats() clusterqueue.QueueStats { return m.queue }

func TestIO0NodeTelemetryWithoutJournalReportsNothing(t *testing.T) {
	_, ok := (&Node{}).Telemetry()
	require.False(t, ok)
}

func TestIO0NodeTelemetrySumsShardsAndCountsLeadership(t *testing.T) {
	cfg := localTestConfig(t)
	cfg.Shards = 3
	cfg.NewMachine = func(id uint64) clusterraft.Machine {
		m := &statsMachine{}
		if id <= 3 {
			m.queue.AppliedEntries[clusterqueue.PublishBatch] = id
			m.queue.AppliedBytes[clusterqueue.PublishBatch] = 10 * id
			m.queue.DeliveryHot = clusterqueue.ReadCount{Bodies: id, Bytes: 100 * id}
			m.queue.DeadLetterReadBytes = 7
		}
		return m
	}
	node, err := OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	for _, queue := range []string{"a", "b", "c", "d", "e", "f"} {
		require.Eventually(t, func() bool {
			_, err := node.Submit(context.Background(), queue, []byte(queue))
			return err == nil
		}, 10*time.Second, 40*time.Millisecond)
	}

	got, ok := node.Telemetry()
	require.True(t, ok)
	require.EqualValues(t, 3, got.GroupsLed, "a one-voter node leads every data shard and not the catalog")
	require.EqualValues(t, 1+2+3, got.Queue.AppliedEntries[clusterqueue.PublishBatch])
	require.EqualValues(t, 10*(1+2+3), got.Queue.AppliedBytes[clusterqueue.PublishBatch])
	require.Equal(t, clusterqueue.ReadCount{Bodies: 6, Bytes: 600}, got.Queue.DeliveryHot)
	require.EqualValues(t, 21, got.Queue.DeadLetterReadBytes, "the catalog group's machine has no stats and adds nothing")
	require.NotZero(t, got.Write.Frames)
	require.NotZero(t, got.Write.Entries)
	require.NotZero(t, got.Write.Syncs)
	require.NotZero(t, got.Write.SyncNanos)
	require.NotZero(t, got.Retention.Extents)
}

type fixedJournal struct {
	nodeJournalOwner
	write     clusterraft.JournalWriteStats
	read      clusterraft.JournalReadStats
	retention clusterraft.JournalRetentionStats
}

func (j fixedJournal) WriteStats() clusterraft.JournalWriteStats         { return j.write }
func (j fixedJournal) ReadStats() clusterraft.JournalReadStats           { return j.read }
func (j fixedJournal) RetentionStats() clusterraft.JournalRetentionStats { return j.retention }

func TestIO0NodeTelemetryReportsTheJournalOnceAndAddsNothingPerShard(t *testing.T) {
	journal := fixedJournal{
		write:     clusterraft.JournalWriteStats{Frames: 3, Syncs: 2, SyncNanos: 9, DirSyncs: 4, DirSyncNanos: 5},
		read:      clusterraft.JournalReadStats{RecentHits: 6, RecentMisses: 1, MissBytes: 77},
		retention: clusterraft.JournalRetentionStats{Used: 8, Extents: 2, PunchSyncs: 1},
	}
	got, ok := (&Node{journal: journal, cfg: Config{Shards: 4}}).Telemetry()
	require.True(t, ok)
	require.Equal(t, journal.write, got.Write, "dir syncs are process-wide and the journal reports them once")
	require.Equal(t, journal.read, got.Read)
	require.Equal(t, journal.retention, got.Retention)
}

func TestIO0NodeTelemetrySkipsShardsThisNodeDoesNotHost(t *testing.T) {
	cfg := localTestConfig(t)
	cfg.NewMachine = func(uint64) clusterraft.Machine {
		m := &statsMachine{}
		m.queue.AppliedEntries[clusterqueue.PublishBatch] = 5
		return m
	}
	node, err := OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	hosted := node.group(1)
	node.groupsMu.Lock()
	delete(node.groups, 1)
	node.groupsMu.Unlock()
	got, ok := node.Telemetry()
	node.groupsMu.Lock()
	node.groups[1] = hosted
	node.groupsMu.Unlock()
	require.True(t, ok)
	require.Zero(t, got.GroupsLed)
	require.Zero(t, got.Queue.AppliedEntries[clusterqueue.PublishBatch])
}
