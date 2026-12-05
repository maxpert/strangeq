package metrics

import (
	"testing"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func gatherClusterTelemetry(t *testing.T, source func() (cluster.Telemetry, bool)) map[string]*dto.MetricFamily {
	t.Helper()
	reg := prometheus.NewRegistry()
	RegisterClusterTelemetry(reg, source)
	families, err := reg.Gather()
	require.NoError(t, err)
	byName := make(map[string]*dto.MetricFamily, len(families))
	for _, f := range families {
		byName[f.GetName()] = f
	}
	return byName
}

func sample(t *testing.T, families map[string]*dto.MetricFamily, name string, label, value string) float64 {
	t.Helper()
	family, ok := families[name]
	require.True(t, ok, "family %s", name)
	for _, m := range family.GetMetric() {
		if label == "" && len(m.GetLabel()) == 0 {
			return valueOf(m)
		}
		for _, l := range m.GetLabel() {
			if l.GetName() == label && l.GetValue() == value {
				return valueOf(m)
			}
		}
	}
	require.Failf(t, "missing series", "%s{%s=%q}", name, label, value)
	return 0
}

func valueOf(m *dto.Metric) float64 {
	if m.GetCounter() != nil {
		return m.GetCounter().GetValue()
	}
	return m.GetGauge().GetValue()
}

func TestIO0ClusterTelemetryExposesEveryFamily(t *testing.T) {
	var tel cluster.Telemetry
	tel.Write = clusterraft.JournalWriteStats{
		Frames: 1, Syncs: 2, Records: 3, Entries: 4, Bytes: 5, BusyNanos: 6e9, IdleWithQueueEmptyNanos: 7e9, BusyRefusals: 8,
		SyncNanos: 9e9, DirSyncs: 10, DirSyncNanos: 11e9, Certifies: 41, CertifyNanos: 42e9, PresyncNanos: 43e9, UncertifiedBytes: 44,
	}
	tel.Read = clusterraft.JournalReadStats{RecentHits: 12, RecentMisses: 13, MissBytes: 14}
	tel.Retention = clusterraft.JournalRetentionStats{
		Used: 100, Extents: 15, SealedBytes: 16, LeasedBytes: 17, PinnedOnlyBytes: 18, OwnerExtentBytes: 19,
		RootExtentBytes: 20, UncoveredBytes: 21, ActiveBytes: 22, DeferredRetiringBytes: 23, PunchSyncs: 24, PunchFailures: 25,
	}
	tel.GroupsLed, tel.WatchLostAlive, tel.HotPayloadBytes = 26, 41, 45
	tel.StreamsOut[3] = clusterwire.RaftStreamStats{Frames: 50, Bytes: 51, IO: 52, Acks: 53, Nacks: 54, Opens: 55}
	tel.StreamsIn[7] = clusterwire.RaftStreamStats{Frames: 60, Bytes: 61, IO: 62, Acks: 63, Nacks: 64, Opens: 65}
	tel.Queue.AppliedEntries[clusterqueue.PublishBatch], tel.Queue.AppliedBytes[clusterqueue.PublishBatch] = 27, 28
	tel.Queue.AppliedEntries[0], tel.Queue.AppliedBytes[0] = 29, 30
	tel.Queue.DeliveryInline = clusterqueue.ReadCount{Bodies: 31, Bytes: 32}
	tel.Queue.DeliveryHot = clusterqueue.ReadCount{Bodies: 33, Bytes: 34}
	tel.Queue.DeliveryCold = clusterqueue.ReadCount{Bodies: 35, Bytes: 36}
	tel.Queue.DeadLetterReadBytes, tel.Queue.BorrowedReadBytes = 37, 38
	tel.Queue.DictBatches, tel.Queue.DictHeadedRecords = 39, 40
	tel.Queue.BodyChecksumsReused, tel.Queue.BodyChecksumsComputed = 45, 46

	f := gatherClusterTelemetry(t, func() (cluster.Telemetry, bool) { return tel, true })
	for name, want := range map[string]float64{
		"amqp_cluster_journal_frames_total": 1, "amqp_cluster_journal_syncs_total": 2, "amqp_cluster_journal_records_total": 3,
		"amqp_cluster_journal_entries_total": 4, "amqp_cluster_journal_bytes_total": 5,
		"amqp_cluster_journal_busy_seconds_total": 6, "amqp_cluster_journal_idle_seconds_total": 7,
		"amqp_cluster_journal_busy_refusals_total": 8, "amqp_cluster_journal_sync_seconds_total": 9,
		"amqp_cluster_journal_dir_syncs_total": 10, "amqp_cluster_journal_dir_sync_seconds_total": 11,
		"amqp_cluster_journal_certifies_total": 41, "amqp_cluster_journal_certify_seconds_total": 42,
		"amqp_cluster_journal_presync_seconds_total": 43, "amqp_cluster_journal_uncertified_bytes": 44,
		"amqp_cluster_journal_recent_entry_hits_total": 12, "amqp_cluster_journal_recent_entry_misses_total": 13,
		"amqp_cluster_journal_recent_entry_miss_bytes_total": 14, "amqp_cluster_journal_extents": 15,
		"amqp_cluster_journal_punch_syncs_total": 24, "amqp_cluster_journal_punch_failures_total": 25,
		"amqp_cluster_raft_groups_led": 26, "amqp_cluster_dead_letter_read_bytes_total": 37,
		"amqp_cluster_borrowed_read_bytes_total": 38, "amqp_cluster_dict_batches_total": 39,
		"amqp_cluster_dict_headed_records_total": 40, "amqp_cluster_peer_watch_lost_alive_total": 41,
		"amqp_cluster_hot_payload_bytes": 45,
	} {
		require.Equal(t, want, sample(t, f, name, "", ""), name)
	}
	for holder, want := range map[string]float64{
		"sealed": 16, "leased": 17, "pinned_only": 18, "owner": 19, "root": 20, "uncovered": 21, "active": 22, "deferred_retiring": 23,
	} {
		require.Equal(t, want, sample(t, f, "amqp_cluster_journal_retention_bytes", "holder", holder), holder)
	}
	require.Len(t, f["amqp_cluster_journal_retention_bytes"].GetMetric(), 8)
	for i, kind := range []string{"frames", "payload_bytes", "io", "acks", "nacks", "opens"} {
		require.EqualValues(t, 50+i, sample(t, f, "amqp_cluster_raft_stream_sent_"+kind+"_total", "lane", "3"), kind)
		require.EqualValues(t, 60+i, sample(t, f, "amqp_cluster_raft_stream_received_"+kind+"_total", "lane", "7"), kind)
		require.Len(t, f["amqp_cluster_raft_stream_sent_"+kind+"_total"].GetMetric(), cluster.RaftDataLanes)
	}
	require.EqualValues(t, 27, sample(t, f, "amqp_cluster_applied_entries_total", "kind", "16"))
	require.EqualValues(t, 28, sample(t, f, "amqp_cluster_applied_bytes_total", "kind", "16"))
	require.EqualValues(t, 29, sample(t, f, "amqp_cluster_applied_entries_total", "kind", "exchange"))
	require.EqualValues(t, 30, sample(t, f, "amqp_cluster_applied_bytes_total", "kind", "exchange"))
	require.Len(t, f["amqp_cluster_applied_entries_total"].GetMetric(), 2, "only kinds that applied something get a series")
	for source, want := range map[string][2]float64{"inline": {31, 32}, "hot": {33, 34}, "cold": {35, 36}} {
		require.Equal(t, want[0], sample(t, f, "amqp_cluster_delivery_total", "source", source), source)
		require.Equal(t, want[1], sample(t, f, "amqp_cluster_delivery_bytes_total", "source", source), source)
	}
	require.EqualValues(t, 45, sample(t, f, "amqp_cluster_apply_body_checksums_total", "source", "reused"))
	require.EqualValues(t, 46, sample(t, f, "amqp_cluster_apply_body_checksums_total", "source", "computed"))
}

func TestIO0ClusterTelemetryReportsNothingWithoutANode(t *testing.T) {
	require.Empty(t, gatherClusterTelemetry(t, func() (cluster.Telemetry, bool) { return cluster.Telemetry{GroupsLed: 3}, false }))
}

func TestIO0ClusterTelemetryReadsTheSourceOnEveryScrape(t *testing.T) {
	var tel cluster.Telemetry
	reg := prometheus.NewRegistry()
	RegisterClusterTelemetry(reg, func() (cluster.Telemetry, bool) { return tel, true })
	for _, want := range []uint64{2, 9} {
		tel.Write.Frames = want
		families, err := reg.Gather()
		require.NoError(t, err)
		for _, f := range families {
			if f.GetName() == "amqp_cluster_journal_frames_total" {
				require.EqualValues(t, want, f.GetMetric()[0].GetCounter().GetValue())
			}
		}
	}
}

func TestClusterTelemetryProposeSendIsCumulative(t *testing.T) {
	var tel cluster.Telemetry
	last := len(clusterraft.LatencyBounds)
	tel.Write.ProposeSend.Counts[0], tel.Write.ProposeSend.Counts[4], tel.Write.ProposeSend.Counts[last] = 1, 2, 3
	tel.Write.ProposeSend.SumNanos = 2e9
	f := gatherClusterTelemetry(t, func() (cluster.Telemetry, bool) { return tel, true })
	family := f["amqp_cluster_raft_propose_send_seconds"]
	require.NotNil(t, family)
	h := family.GetMetric()[0].GetHistogram()
	require.EqualValues(t, 6, h.GetSampleCount(), "the overflow slot counts toward the total")
	require.Equal(t, 2.0, h.GetSampleSum())
	cumulative := make(map[float64]uint64)
	for _, b := range h.GetBucket() {
		cumulative[b.GetUpperBound()] = b.GetCumulativeCount()
	}
	require.Len(t, cumulative, last)
	require.EqualValues(t, 1, cumulative[clusterraft.LatencyBounds[0].Seconds()])
	require.EqualValues(t, 1, cumulative[clusterraft.LatencyBounds[3].Seconds()])
	require.EqualValues(t, 3, cumulative[clusterraft.LatencyBounds[4].Seconds()])
	require.EqualValues(t, 3, cumulative[clusterraft.LatencyBounds[last-1].Seconds()])
}
