package server

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/stretchr/testify/require"
)

type diskSpy struct {
	NoOpMetricsCollector
	mu   sync.Mutex
	used float64
}

func (d *diskSpy) UpdateDiskMetrics(_, usedBytes float64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.used = usedBytes
}

func (d *diskSpy) usedBytes() float64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.used
}

func newDiskServer(t *testing.T, broker UnifiedBroker, dir string) (*Server, *diskSpy) {
	t.Helper()
	spy := &diskSpy{}
	cfg := &config.AMQPConfig{}
	cfg.Storage.Path = dir
	return &Server{Broker: broker, Config: cfg, MetricsCollector: spy, StartTime: time.Now()}, spy
}

func TestIO0SystemMetricsInterval(t *testing.T) {
	cluster, _ := newDiskServer(t, &ClusterBroker{}, t.TempDir())
	require.Equal(t, 5*time.Second, cluster.systemMetricsInterval())
	single, _ := newDiskServer(t, nil, t.TempDir())
	require.Equal(t, 60*time.Second, single.systemMetricsInterval())
}

func TestIO0DiskUsageRefreshesInClusterMode(t *testing.T) {
	dir := t.TempDir()
	srv, spy := newDiskServer(t, &ClusterBroker{}, dir)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.startSystemMetricsCollection(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	require.Less(t, spy.usedBytes(), float64(64<<10), "the startup sample sees an empty data dir")

	payload := make([]byte, 4<<20)
	for i := range payload {
		payload[i] = byte(i)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "journal.seg"), payload, 0o600))
	require.Eventually(t, func() bool { return spy.usedBytes() >= float64(len(payload)) },
		9*time.Second, 100*time.Millisecond, "a cluster broker re-walks the data dir every 5 s")
}

// TestRuntimeStatsRefreshAtRabbitMQInterval: memory and goroutine gauges are
// refreshed at RabbitMQ's collect_statistics_interval (5 s) on every node,
// independent of the data-dir walk interval.
func TestRuntimeStatsRefreshAtRabbitMQInterval(t *testing.T) {
	require.Equal(t, 5*time.Second, statsInterval)
}

// BenchmarkCollectRuntimeMetrics is the cost paid every statsInterval.
func BenchmarkCollectRuntimeMetrics(b *testing.B) {
	srv := &Server{MetricsCollector: &NoOpMetricsCollector{}, StartTime: time.Now()}
	for i := 0; i < b.N; i++ {
		srv.collectRuntimeMetrics()
	}
}
