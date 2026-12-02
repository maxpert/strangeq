package metrics

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// sanitize makes a unique Prometheus namespace from a test name.
func sanitize(name string) string {
	return nonAlnum.ReplaceAllString(name, "_")
}

type fakeQueueStats struct {
	stats []QueueStat
}

func (f fakeQueueStats) QueueStats() []QueueStat { return f.stats }

func TestQueuePoller_PopulatesAndDeletes(t *testing.T) {
	c := NewCollector("wse_poller_" + sanitize(t.Name()))
	p := &queuePoller{collector: c}

	p.pollOnce(fakeQueueStats{stats: []QueueStat{
		{Name: "q1", VHost: "/", Ready: 5, ReadyKnown: true, Consumers: 2},
		{Name: "q2", VHost: "/", Ready: 0, ReadyKnown: false, Consumers: 1},
	}}, func() uint32 { return 1 }) // AlarmMemory

	assert.Equal(t, 5.0, testutil.ToFloat64(c.QueueMessagesReady.WithLabelValues("q1", "/")))
	assert.Equal(t, 2.0, testutil.ToFloat64(c.QueueConsumers.WithLabelValues("q1", "/")))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.QueueConsumers.WithLabelValues("q2", "/")))
	assert.Equal(t, 2.0, testutil.ToFloat64(c.QueuesTotal))
	assert.Equal(t, 0.0, testutil.ToFloat64(c.QueueMessagesUnacked.WithLabelValues("q1", "/")),
		"unacked must not be fabricated")

	// q2 has no ready count: no series may be created at all.
	assert.Equal(t, 1, testutil.CollectAndCount(c.QueueMessagesReady),
		"only q1 has a known ready count")

	// Alarm memory set, disk clear.
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ResourceAlarmActive.WithLabelValues("memory")))
	assert.Equal(t, 0.0, testutil.ToFloat64(c.ResourceAlarmActive.WithLabelValues("disk")))

	// Second tick: q2 vanished; its consumer series is deleted.
	p.pollOnce(fakeQueueStats{stats: []QueueStat{
		{Name: "q1", VHost: "/", Ready: 3, ReadyKnown: true, Consumers: 1},
	}}, func() uint32 { return 0 })
	assert.Equal(t, 3.0, testutil.ToFloat64(c.QueueMessagesReady.WithLabelValues("q1", "/")))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.QueuesTotal))
	assert.Equal(t, 1, testutil.CollectAndCount(c.QueueConsumers),
		"q2 consumer series should be deleted, leaving only q1")
	assert.Equal(t, 0.0, testutil.ToFloat64(c.ResourceAlarmActive.WithLabelValues("memory")))
}

func TestQueuePoller_CardinalityLimit(t *testing.T) {
	c := NewCollector("wse_poller_limit_" + sanitize(t.Name()))
	p := &queuePoller{collector: c}

	stats := make([]QueueStat, maxQueueSeries+1)
	for i := range stats {
		stats[i] = QueueStat{Name: "q" + strings.Repeat("x", i+1), VHost: "/", Ready: 1, ReadyKnown: true}
	}
	p.pollOnce(fakeQueueStats{stats: stats}, nil)

	// Only the authoritative total is published; per-queue series are skipped.
	assert.Equal(t, float64(len(stats)), testutil.ToFloat64(c.QueuesTotal))
	assert.Equal(t, 0, testutil.CollectAndCount(c.QueueConsumers))
}

// TestQueuePoller_AlarmGaugeUpdatesPastQueueCap pins that the alarm gauge keeps
// tracking the broker when the per-queue cap is exceeded.
func TestQueuePoller_AlarmGaugeUpdatesPastQueueCap(t *testing.T) {
	c := NewCollector("wse_poller_alarmcap_" + sanitize(t.Name()))
	p := &queuePoller{collector: c}

	stats := make([]QueueStat, maxQueueSeries+1)
	for i := range stats {
		stats[i] = QueueStat{Name: "q" + strings.Repeat("x", i+1), VHost: "/", Ready: 1, ReadyKnown: true}
	}
	state := alarmDisk
	p.pollOnce(fakeQueueStats{stats: stats}, func() uint32 { return state })
	assert.Equal(t, 0.0, testutil.ToFloat64(c.ResourceAlarmActive.WithLabelValues("memory")))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ResourceAlarmActive.WithLabelValues("disk")))

	state = alarmMemory
	p.pollOnce(fakeQueueStats{stats: stats}, func() uint32 { return state })
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ResourceAlarmActive.WithLabelValues("memory")))
	assert.Equal(t, 0.0, testutil.ToFloat64(c.ResourceAlarmActive.WithLabelValues("disk")))
	assert.Equal(t, 0, testutil.CollectAndCount(c.QueueConsumers), "the per-queue cap still holds")
}

// TestQueuePoller_AlarmGaugeUpdatesWithoutQueueProvider pins the alarm gauge
// when no queue provider is wired.
func TestQueuePoller_AlarmGaugeUpdatesWithoutQueueProvider(t *testing.T) {
	c := NewCollector("wse_poller_noq_" + sanitize(t.Name()))
	p := &queuePoller{collector: c}
	p.pollOnce(nil, func() uint32 { return alarmDisk })
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ResourceAlarmActive.WithLabelValues("disk")))
}

func TestQueuePoller_VHostLabel(t *testing.T) {
	c := NewCollector("wse_poller_vhost_" + sanitize(t.Name()))
	p := &queuePoller{collector: c}
	p.pollOnce(fakeQueueStats{stats: []QueueStat{
		{Name: "q", VHost: "", Ready: 1, ReadyKnown: true, Consumers: 1},
	}}, nil)
	// An empty vhost is normalized to "/" so the label is consistent with
	// the rest of the queue gauges.
	assert.Equal(t, 1.0, testutil.ToFloat64(c.QueueMessagesReady.WithLabelValues("q", "/")))
	require.Equal(t, 1, testutil.CollectAndCount(c.QueueMessagesReady))
}

// TestDefaultPollIntervalIsRabbitMQCollectInterval: queue depth gauges are at
// most RabbitMQ's collect_statistics_interval (5000 ms) stale.
func TestDefaultPollIntervalIsRabbitMQCollectInterval(t *testing.T) {
	if DefaultPollInterval != 5*time.Second {
		t.Fatalf("DefaultPollInterval = %v, want 5s", DefaultPollInterval)
	}
}
