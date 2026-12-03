package main

import (
	"context"
	"crypto/rand"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/metrics"
	"github.com/maxpert/amqp-go/server"
	"github.com/prometheus/client_golang/prometheus"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// perMessageBudget is the most one node's journal writer may do per message,
// published and consumed, measured over 8 runs on darwin/arm64. Batching depends
// on timing, so syncs and records are twice the worst run. Bytes barely move
// between runs, so they get 10% over the worst. Busy refusals are rare and
// discrete: the worst run saw 2 in 20,000, so the ceiling is 10.
type perMessageBudget struct {
	syncs, records, bytes, busyRefusals float64
}

var writeBudgets = map[string]perMessageBudget{
	"process": {syncs: 0.001, records: 0.8, bytes: 1265, busyRefusals: 0.0005},
	"barrier": {syncs: 0.113, records: 0.113, bytes: 1193, busyRefusals: 0.0005},
	"strict3": {syncs: 0.135, records: 0.135, bytes: 1193, busyRefusals: 0.0005},
}

const (
	budgetMessages    = 20000
	budgetBodyBytes   = 1024
	budgetOutstanding = 1000
	budgetPrefetch    = 100
)

func TestWriteBudgetOneNodeProcess(t *testing.T) {
	runWriteBudget(t, "process", 1, interfaces.DurabilityProcess)
}
func TestWriteBudgetOneNodeBarrier(t *testing.T) {
	runWriteBudget(t, "barrier", 1, interfaces.DurabilityBarrier)
}
func TestWriteBudgetThreeNodeStrict(t *testing.T) {
	runWriteBudget(t, "strict3", 3, interfaces.DurabilityBarrier)
}

func runWriteBudget(t *testing.T, name string, brokers int, durability string) {
	if testing.Short() {
		t.Skip("write budget runs a 20,000 message workload")
	}
	const queue = "write-budget"
	var nodes []testClusterBroker
	if brokers == 1 {
		nodes = newTestCluster(t, 1, 1, 1)
		nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
		nodes[0].config.Storage.Durability = durability
		nodes[0].start(t, false)
	} else {
		nodes = newTestCluster(t, brokers, brokers, 1)
		for i := range nodes {
			nodes[i].config.Storage.Durability = durability
			_, err := openCluster(nodes[i].config, true)
			require.NoError(t, err)
		}
		for i := range nodes {
			nodes[i].start(t, false)
		}
	}
	producerConn := waitQueue(t, &nodes[0], queue, false)
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}

	before := make([]clusterraft.JournalWriteStats, len(nodes))
	for i := range nodes {
		before[i] = journalStats(t, &nodes[i])
	}
	body := make([]byte, budgetBodyBytes)
	_, err := rand.Read(body)
	require.NoError(t, err)
	publishAndConsume(t, &nodes[0], producerConn, queue, body)
	waitClusterQueueDepth(t, &nodes[0], queue, 0, 0)

	budget := writeBudgets[name]
	per := func(after, before uint64) float64 { return float64(after-before) / budgetMessages }
	got := make([]perMessageBudget, len(nodes))
	for i := range nodes {
		after := journalStats(t, &nodes[i])
		got[i] = perMessageBudget{
			syncs: per(after.Syncs, before[i].Syncs), records: per(after.Records, before[i].Records),
			bytes: per(after.Bytes, before[i].Bytes), busyRefusals: per(after.BusyRefusals, before[i].BusyRefusals),
		}
		t.Logf("%s node %d per message: syncs=%.4f records=%.4f bytes=%.1f busy=%.5f (frames %d entries %d)", name, i+1,
			got[i].syncs, got[i].records, got[i].bytes, got[i].busyRefusals, after.Frames-before[i].Frames, after.Entries-before[i].Entries)
	}
	for i, g := range got {
		require.LessOrEqual(t, g.syncs, budget.syncs, "node %d syncs per message", i+1)
		require.LessOrEqual(t, g.records, budget.records, "node %d records per message", i+1)
		require.LessOrEqual(t, g.bytes, budget.bytes, "node %d bytes per message", i+1)
		require.LessOrEqual(t, g.busyRefusals, budget.busyRefusals, "node %d busy refusals per message", i+1)
	}
}

func journalStats(t testing.TB, broker *testClusterBroker) clusterraft.JournalWriteStats {
	t.Helper()
	stats, ok := broker.node.JournalWriteStats()
	require.True(t, ok)
	return stats
}

// One producer holds up to budgetOutstanding unconfirmed publishes while one
// consumer with a budgetPrefetch window acks every delivery.
func publishAndConsume(t *testing.T, broker *testClusterBroker, producerConn *amqp.Connection, queue string, body []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	consumerCh := openClusterChannel(t, broker.dial(t))
	require.NoError(t, consumerCh.Qos(budgetPrefetch, 0, false))
	deliveries, err := consumerCh.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	consumed := make(chan error, 1)
	go func() {
		for n := 0; n < budgetMessages; n++ {
			select {
			case d, ok := <-deliveries:
				if !ok {
					consumed <- context.Canceled
					return
				}
				if err := d.Ack(false); err != nil {
					consumed <- err
					return
				}
			case <-ctx.Done():
				consumed <- ctx.Err()
				return
			}
		}
		consumed <- nil
	}()

	producerCh := openClusterChannel(t, producerConn)
	require.NoError(t, producerCh.Confirm(false))
	confirms := producerCh.NotifyPublish(make(chan amqp.Confirmation, budgetOutstanding))
	window := make(chan struct{}, budgetOutstanding)
	var confirmed sync.WaitGroup
	confirmed.Add(1)
	var nacked int
	go func() {
		defer confirmed.Done()
		for n := 0; n < budgetMessages; n++ {
			select {
			case c, ok := <-confirms:
				if !ok || !c.Ack {
					nacked++
				}
				<-window
			case <-ctx.Done():
				nacked++
				return
			}
		}
	}()
	for n := 0; n < budgetMessages; n++ {
		window <- struct{}{}
		require.NoError(t, producerCh.PublishWithContext(ctx, "", queue, false, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}))
	}
	confirmed.Wait()
	require.Zero(t, nacked, "every publish must be confirmed")
	require.NoError(t, <-consumed)
}

func TestJournalWriteStatsLineNamesEveryCounter(t *testing.T) {
	line := journalWriteStatsLine(clusterraft.JournalWriteStats{Frames: 1, Syncs: 2, Records: 3, Entries: 4, Bytes: 5, BusyNanos: 6, IdleWithQueueEmptyNanos: 7, BusyRefusals: 8,
		SyncNanos: 9, DirSyncs: 10, DirSyncNanos: 11, Certifies: 12, CertifyNanos: 13, PresyncNanos: 14, UncertifiedBytes: 15})
	require.Equal(t, "journal write stats: frames=1 syncs=2 records=3 entries=4 bytes=5 busy_ns=6 idle_ns=7 busy_refusals=8 sync_ns=9 dir_syncs=10 dir_sync_ns=11 certifies=12 certify_ns=13 presync_ns=14 uncertified_bytes=15", line)
}

// A local node with two shards publishes and consumes 100 messages, and the
// registry then reports what the journal, the raft groups and the queue
// machines did.
func TestIO0ClusterMetricsScrape(t *testing.T) {
	const queue, exchange, messages, shards = "io0-scrape", "io0-scrape-x", 100, 2
	nodes := newTestCluster(t, 1, 1, 1)
	nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: shards}
	nodes[0].start(t, false)
	reg := prometheus.NewRegistry()
	metrics.RegisterClusterTelemetry(reg, nodes[0].node.Telemetry)

	conn := waitQueue(t, &nodes[0], queue, false)
	waitClusterBroker(t, &nodes[0])
	ch := openClusterChannel(t, conn)
	require.NoError(t, ch.ExchangeDeclare(exchange, "direct", true, false, false, false, nil))
	require.NoError(t, ch.QueueBind(queue, queue, exchange, false, nil))
	require.NoError(t, ch.Confirm(false))
	require.NoError(t, ch.Qos(messages, 0, false))
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	// Publishing without waiting on each confirm lets the broker batch them.
	confirms := make([]*amqp.DeferredConfirmation, messages)
	for i := range confirms {
		confirms[i], err = ch.PublishWithDeferredConfirmWithContext(context.Background(), "", queue, true, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: []byte("scrape")})
		require.NoError(t, err)
	}
	for _, confirm := range confirms {
		ok, err := confirm.WaitContext(context.Background())
		require.NoError(t, err)
		require.True(t, ok)
	}
	for i := 0; i < messages; i++ {
		select {
		case d := <-deliveries:
			require.NoError(t, d.Ack(false))
		case <-time.After(10 * time.Second):
			t.Fatalf("delivery %d never arrived", i)
		}
	}

	scraped := func(name string, labels map[string]string) float64 {
		families, err := reg.Gather()
		require.NoError(t, err)
		for _, family := range families {
			if family.GetName() != name {
				continue
			}
		metric:
			for _, m := range family.GetMetric() {
				for _, l := range m.GetLabel() {
					if want, ok := labels[l.GetName()]; !ok || want != l.GetValue() {
						continue metric
					}
				}
				if len(m.GetLabel()) != len(labels) {
					continue
				}
				switch {
				case m.GetCounter() != nil:
					return m.GetCounter().GetValue()
				case m.GetGauge() != nil:
					return m.GetGauge().GetValue()
				}
			}
		}
		return -1
	}
	require.Greater(t, scraped("amqp_cluster_applied_entries_total", map[string]string{"kind": "16"}), 0.0, "publish batches applied")
	require.Greater(t, scraped("amqp_cluster_applied_entries_total", map[string]string{"kind": "exchange"}), 0.0, "exchange entries applied")
	require.Greater(t, scraped("amqp_cluster_applied_bytes_total", map[string]string{"kind": "16"}), 0.0)
	var delivered float64
	for _, source := range []string{"inline", "hot", "cold"} {
		delivered += scraped("amqp_cluster_delivery_total", map[string]string{"source": source})
	}
	require.Greater(t, delivered, 0.0, "deliveries counted by source")
	require.Greater(t, scraped("amqp_cluster_journal_frames_total", nil), 0.0)
	require.Greater(t, scraped("amqp_cluster_journal_entries_total", nil), 0.0)
	require.Greater(t, scraped("amqp_cluster_journal_sync_seconds_total", nil), 0.0)
	require.Greater(t, scraped("amqp_cluster_journal_dir_syncs_total", nil), 0.0)
	require.EqualValues(t, shards, scraped("amqp_cluster_raft_groups_led", nil))
}

func TestConsumerDeliveryStatsLineNamesBothCounters(t *testing.T) {
	require.Equal(t, "consumer delivery stats: claim_commands=0 push_pages=0 borrow_local_hits=0 lend_capacity_holds=0 dead_letter_copy_bytes=0 lend_capacity_retries=0", consumerDeliveryStatsLine(server.NewClusterBroker(nil)))
}
