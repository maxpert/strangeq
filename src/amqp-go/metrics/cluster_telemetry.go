package metrics

import (
	"strconv"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/prometheus/client_golang/prometheus"
)

const clusterTelemetryNamespace = "amqp"

// clusterTelemetry exposes a cluster node's journal, raft and queue-machine
// counters. It reads the node once per scrape and keeps no state, so the hot
// paths pay nothing. Series are bounded: holder has 8 values, source 3, and
// kind at most clusterqueue.QueueKindSlots, of which only the kinds that
// applied an entry appear.
type clusterTelemetry struct {
	source func() (cluster.Telemetry, bool)

	frames, syncs, records, entries, bytes, busyRefusals *prometheus.Desc
	busySeconds, idleSeconds, syncSeconds                *prometheus.Desc
	dirSyncs, dirSyncSeconds                             *prometheus.Desc
	certifies, certifySeconds, presyncSeconds            *prometheus.Desc
	uncertifiedBytes                                     *prometheus.Desc
	retention, extents, punchSyncs, punchFailures        *prometheus.Desc
	recentHits, recentMisses, recentMissBytes            *prometheus.Desc
	groupsLed, watchLostAlive, proposeSend               *prometheus.Desc
	appliedEntries, appliedBytes                         *prometheus.Desc
	deliveries, deliveryBytes                            *prometheus.Desc
	deadLetterReadBytes, borrowedReadBytes               *prometheus.Desc
	dictBatches, dictHeadedRecords                       *prometheus.Desc
	applyBodyChecksums                                   *prometheus.Desc
	hotPayloadBytes                                      *prometheus.Desc
	// streams holds the raft stream families: sent then received, each as
	// frames, bytes, socket operations, ACKs, NACKs and opens, by lane.
	streams [2][6]*prometheus.Desc
}

// RegisterClusterTelemetry registers the amqp_cluster_* families on reg. They
// read source at every scrape and report nothing while it returns false (a
// broker without a cluster node).
func RegisterClusterTelemetry(reg prometheus.Registerer, source func() (cluster.Telemetry, bool)) {
	desc := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(clusterTelemetryNamespace, "", name), help, labels, nil)
	}
	var streams [2][6]*prometheus.Desc
	directions := [2]struct{ name, verb, io string }{
		{"sent", "wrote", "Socket writes"}, {"received", "read", "Connection reads"},
	}
	for d, direction := range directions {
		// ACKs travel against the frames: the side that wrote the frames read the ACKs.
		ackVerb := directions[1-d].verb
		for k, kind := range []struct{ name, help string }{
			{"frames", "Raft stream frames this node " + direction.verb},
			{"payload_bytes", "Payload bytes of the Raft stream frames this node " + direction.verb},
			{"io", direction.io + " of this node's Raft streams"},
			{"acks", "ACK frames this node " + ackVerb + " for those frames"},
			{"nacks", "NACK frames this node " + ackVerb + " for those frames"},
			{"opens", "Raft streams established"},
		} {
			streams[d][k] = desc("cluster_raft_stream_"+direction.name+"_"+kind.name+"_total", kind.help, "lane")
		}
	}
	reg.MustRegister(&clusterTelemetry{
		source:  source,
		streams: streams,

		frames:         desc("cluster_journal_frames_total", "Frames the node journal writer wrote"),
		syncs:          desc("cluster_journal_syncs_total", "Physical syncs of the node journal"),
		records:        desc("cluster_journal_records_total", "Records the node journal writer wrote"),
		entries:        desc("cluster_journal_entries_total", "Raft entries the node journal writer wrote"),
		bytes:          desc("cluster_journal_bytes_total", "Bytes the node journal writer wrote"),
		busyRefusals:   desc("cluster_journal_busy_refusals_total", "Proposals refused as busy before entering the log"),
		busySeconds:    desc("cluster_journal_busy_seconds_total", "Time the journal writer spent working"),
		idleSeconds:    desc("cluster_journal_idle_seconds_total", "Time the journal writer waited with nothing queued"),
		syncSeconds:    desc("cluster_journal_sync_seconds_total", "Time the journal writer spent inside syncs"),
		dirSyncs:       desc("cluster_journal_dir_syncs_total", "Directory syncs by this process"),
		dirSyncSeconds: desc("cluster_journal_dir_sync_seconds_total", "Time this process spent in directory syncs"),

		certifies:        desc("cluster_journal_certifies_total", "Physical roots a process-durable journal published"),
		certifySeconds:   desc("cluster_journal_certify_seconds_total", "Time the journal writer spent publishing physical roots"),
		presyncSeconds:   desc("cluster_journal_presync_seconds_total", "Time the presync helper spent syncing a root's sealed closure"),
		uncertifiedBytes: desc("cluster_journal_uncertified_bytes", "Journal bytes written past the last physical root"),

		retention:     desc("cluster_journal_retention_bytes", "Journal bytes by what holds them", "holder"),
		extents:       desc("cluster_journal_extents", "Journal extents on disk"),
		punchSyncs:    desc("cluster_journal_punch_syncs_total", "Syncs the journal punch worker issued"),
		punchFailures: desc("cluster_journal_punch_failures_total", "Journal punch passes that failed"),

		recentHits:      desc("cluster_journal_recent_entry_hits_total", "Raft entry reads served from the recent-entry cache"),
		recentMisses:    desc("cluster_journal_recent_entry_misses_total", "Raft entry reads that went to disk"),
		recentMissBytes: desc("cluster_journal_recent_entry_miss_bytes_total", "Bytes the missed entry reads took from disk"),

		groupsLed:      desc("cluster_raft_groups_led", "Data shards this node currently leads"),
		watchLostAlive: desc("cluster_peer_watch_lost_alive_total", "Peer watch streams that ended from the peer's side while its process lived"),
		proposeSend: desc("cluster_raft_propose_send_seconds",
			"Leader wait from Raft accepting a proposal to the Ready that sends its entry to the followers"),

		appliedEntries: desc("cluster_applied_entries_total", "Entries the queue machines applied, by command kind (exchange for exchange entries)", "kind"),
		appliedBytes:   desc("cluster_applied_bytes_total", "Bytes of the entries the queue machines applied, by command kind", "kind"),

		deliveries:    desc("cluster_delivery_total", "Bodies appended to delivery frames, by where they were read from", "source"),
		deliveryBytes: desc("cluster_delivery_bytes_total", "Body bytes appended to delivery frames, by source", "source"),

		deadLetterReadBytes: desc("cluster_dead_letter_read_bytes_total", "Body bytes read for dead-letter pages"),
		borrowedReadBytes:   desc("cluster_borrowed_read_bytes_total", "Body bytes read for lent-body replies"),

		dictBatches:       desc("cluster_dict_batches_total", "Publish batches applied with a header dictionary"),
		dictHeadedRecords: desc("cluster_dict_headed_records_total", "Records stored without their own envelope header, by dictionary"),

		applyBodyChecksums: desc("cluster_apply_body_checksums_total", "Large bodies apply stored cold, by where their CRC32C came from: reused from the journal append or computed", "source"),
		hotPayloadBytes:    desc("cluster_hot_payload_bytes", "Bytes the node's hot payload caches charge to its budget"),
	})
}

func (c *clusterTelemetry) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		c.frames, c.syncs, c.records, c.entries, c.bytes, c.busyRefusals, c.busySeconds, c.idleSeconds, c.syncSeconds,
		c.dirSyncs, c.dirSyncSeconds, c.certifies, c.certifySeconds, c.presyncSeconds, c.uncertifiedBytes, c.retention, c.extents, c.punchSyncs, c.punchFailures,
		c.recentHits, c.recentMisses, c.recentMissBytes, c.groupsLed, c.watchLostAlive, c.proposeSend, c.appliedEntries, c.appliedBytes,
		c.deliveries, c.deliveryBytes, c.deadLetterReadBytes, c.borrowedReadBytes,
		c.dictBatches, c.dictHeadedRecords, c.applyBodyChecksums, c.hotPayloadBytes,
	} {
		ch <- d
	}
	for _, direction := range c.streams {
		for _, d := range direction {
			ch <- d
		}
	}
}

func (c *clusterTelemetry) Collect(ch chan<- prometheus.Metric) {
	t, ok := c.source()
	if !ok {
		return
	}
	counter := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v, labels...)
	}
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	const seconds = 1e-9
	w, r, h := t.Write, t.Read, t.Retention
	counter(c.frames, float64(w.Frames))
	counter(c.syncs, float64(w.Syncs))
	counter(c.records, float64(w.Records))
	counter(c.entries, float64(w.Entries))
	counter(c.bytes, float64(w.Bytes))
	counter(c.busyRefusals, float64(w.BusyRefusals))
	counter(c.busySeconds, float64(w.BusyNanos)*seconds)
	counter(c.idleSeconds, float64(w.IdleWithQueueEmptyNanos)*seconds)
	counter(c.syncSeconds, float64(w.SyncNanos)*seconds)
	counter(c.dirSyncs, float64(w.DirSyncs))
	counter(c.dirSyncSeconds, float64(w.DirSyncNanos)*seconds)
	counter(c.certifies, float64(w.Certifies))
	counter(c.certifySeconds, float64(w.CertifyNanos)*seconds)
	counter(c.presyncSeconds, float64(w.PresyncNanos)*seconds)
	gauge(c.uncertifiedBytes, float64(w.UncertifiedBytes))

	for _, holder := range []struct {
		name  string
		bytes uint64
	}{
		{"sealed", h.SealedBytes}, {"leased", h.LeasedBytes}, {"pinned_only", h.PinnedOnlyBytes},
		{"owner", h.OwnerExtentBytes}, {"root", h.RootExtentBytes}, {"uncovered", h.UncoveredBytes},
		{"active", h.ActiveBytes}, {"deferred_retiring", h.DeferredRetiringBytes},
	} {
		gauge(c.retention, float64(holder.bytes), holder.name)
	}
	gauge(c.extents, float64(h.Extents))
	counter(c.punchSyncs, float64(h.PunchSyncs))
	counter(c.punchFailures, float64(h.PunchFailures))

	counter(c.recentHits, float64(r.RecentHits))
	counter(c.recentMisses, float64(r.RecentMisses))
	counter(c.recentMissBytes, float64(r.MissBytes))
	gauge(c.groupsLed, float64(t.GroupsLed))
	counter(c.watchLostAlive, float64(t.WatchLostAlive))
	ch <- latencyHistogram(c.proposeSend, w.ProposeSend)
	streams := [2]*[cluster.RaftDataLanes]clusterwire.RaftStreamStats{&t.StreamsOut, &t.StreamsIn}
	for d, lanes := range streams {
		for lane := range lanes {
			s := &lanes[lane]
			for k, value := range [6]uint64{s.Frames, s.Bytes, s.IO, s.Acks, s.Nacks, s.Opens} {
				ch <- prometheus.MustNewConstMetric(c.streams[d][k], prometheus.CounterValue, float64(value), strconv.Itoa(lane))
			}
		}
	}

	q := t.Queue
	for kind := range q.AppliedEntries {
		if q.AppliedEntries[kind] == 0 {
			continue
		}
		label := strconv.Itoa(kind)
		if kind == 0 {
			label = "exchange"
		}
		counter(c.appliedEntries, float64(q.AppliedEntries[kind]), label)
		counter(c.appliedBytes, float64(q.AppliedBytes[kind]), label)
	}
	for _, source := range []struct {
		name  string
		reads clusterqueue.ReadCount
	}{{"inline", q.DeliveryInline}, {"hot", q.DeliveryHot}, {"cold", q.DeliveryCold}} {
		counter(c.deliveries, float64(source.reads.Bodies), source.name)
		counter(c.deliveryBytes, float64(source.reads.Bytes), source.name)
	}
	counter(c.deadLetterReadBytes, float64(q.DeadLetterReadBytes))
	counter(c.borrowedReadBytes, float64(q.BorrowedReadBytes))
	counter(c.dictBatches, float64(q.DictBatches))
	counter(c.dictHeadedRecords, float64(q.DictHeadedRecords))
	counter(c.applyBodyChecksums, float64(q.BodyChecksumsReused), "reused")
	counter(c.applyBodyChecksums, float64(q.BodyChecksumsComputed), "computed")
	gauge(c.hotPayloadBytes, float64(t.HotPayloadBytes))
}

// latencyHistogram turns per-bucket counts into Prometheus's cumulative form.
func latencyHistogram(d *prometheus.Desc, h clusterraft.LatencyHistogram) prometheus.Metric {
	buckets := make(map[float64]uint64, len(clusterraft.LatencyBounds))
	var cumulative uint64
	for i, bound := range clusterraft.LatencyBounds {
		cumulative += h.Counts[i]
		buckets[bound.Seconds()] = cumulative
	}
	return prometheus.MustNewConstHistogram(d, h.Count(), float64(h.SumNanos)*1e-9, buckets)
}
