package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A fresh private-registry collector per test avoids the process-global
// duplicate-registration panic and keeps the "amqp" namespace stable.
func newTestCollector(t *testing.T) *Collector {
	t.Helper()
	return newCollector(prometheus.NewRegistry(), "amqp")
}

// TestPublishDeliveryCounters checks that the bounded-reason families move.
func TestPublishDeliveryCounters(t *testing.T) {
	c := newTestCollector(t)
	c.RecordPublishRefused("x_max_length")
	c.RecordPublishRefused("unresolved")
	c.RecordPublishRefused("unresolved")
	c.RecordConsumerRegisterError()
	c.RecordDepthGateArmed()
	c.RecordReaderPaused()
	c.RecordDeliverySendError()
	c.RecordDeliveriesRequeued("write_error", 3)
	c.RecordDeliveriesDropped("consumer_removed", 1)

	assert.Equal(t, 1.0, testutil.ToFloat64(c.PublishRefusedTotal.WithLabelValues("x_max_length")))
	assert.Equal(t, 2.0, testutil.ToFloat64(c.PublishRefusedTotal.WithLabelValues("unresolved")))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ConsumerRegisterErrorsTotal))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.DepthGateArmedTotal))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ReaderPausedTotal))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.DeliverySendErrorsTotal))
	assert.Equal(t, 3.0, testutil.ToFloat64(c.DeliveriesRequeuedTotal.WithLabelValues("write_error")))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.DeliveriesDroppedTotal.WithLabelValues("consumer_removed")))
}

// TestLifecycleCounters verifies the connection, shutdown, alarm and panic counters.
func TestLifecycleCounters(t *testing.T) {
	c := newTestCollector(t)
	c.RecordConnectionClosedByCause("client_eof")
	c.RecordConnectionClosedByCause("heartbeat_timeout")
	c.RecordShutdown("clean", 0.5)
	c.RecordShutdownConnectionForced()
	c.RecordShutdownConnectionForced()
	c.RecordStorageCloseError()
	c.RecordResourceAlarmTrip("memory")
	c.RecordPanic("reader")

	assert.Equal(t, 1.0, testutil.ToFloat64(c.ConnectionsClosedByCauseTotal.WithLabelValues("client_eof")))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ConnectionsClosedByCauseTotal.WithLabelValues("heartbeat_timeout")))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ShutdownTotal.WithLabelValues("clean")))
	assert.Equal(t, 1, testutil.CollectAndCount(c.ShutdownDurationSeconds))
	assert.Equal(t, 2.0, testutil.ToFloat64(c.ShutdownConnectionsForcedTotal))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.StorageCloseErrorsTotal))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ResourceAlarmTripsTotal.WithLabelValues("memory")))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.PanicsTotal.WithLabelValues("reader")))
}

// TestLiveGauges_ReadAtScrape checks that the three gauges track the
// bound accessor with no Set call.
func TestLiveGauges_ReadAtScrape(t *testing.T) {
	c := newTestCollector(t)
	var depth, paused, inflight int64
	c.BindDepthGateStats(func() int64 { return depth })
	c.BindReaderPausedStats(func() int64 { return paused })
	c.BindMessagesInflightStats(func() int64 { return inflight })

	assert.Equal(t, 0.0, testutil.ToFloat64(c.DepthGatedCurrent))
	assert.Equal(t, 0.0, testutil.ToFloat64(c.ReaderPausedCurrent))
	assert.Equal(t, 0.0, testutil.ToFloat64(c.MessagesInflight))

	depth, paused, inflight = 2, 1, 42
	assert.Equal(t, 2.0, testutil.ToFloat64(c.DepthGatedCurrent))
	assert.Equal(t, 1.0, testutil.ToFloat64(c.ReaderPausedCurrent))
	assert.Equal(t, 42.0, testutil.ToFloat64(c.MessagesInflight))

	var pursuing int
	var oldest time.Duration
	c.BindSessionPursuitStats(func() (int, time.Duration) { return pursuing, oldest })
	assert.Equal(t, 0.0, testutil.ToFloat64(c.SessionsInPursuit))
	pursuing, oldest = 3, 1500*time.Millisecond
	assert.Equal(t, 3.0, testutil.ToFloat64(c.SessionsInPursuit))
	assert.Equal(t, 1.5, testutil.ToFloat64(c.SessionPursuitOldestSecs))

	// Unbound collectors read 0 rather than panicking.
	bare := newTestCollector(t)
	assert.Equal(t, 0.0, testutil.ToFloat64(bare.DepthGatedCurrent))
	assert.Equal(t, 0.0, testutil.ToFloat64(bare.SessionsInPursuit))
}

// TestMQTTLiveDroppedReadAtScrape checks the live-subscriber drop counter
// reads the MQTT server's count at scrape time under reason qos0_backlog.
func TestMQTTLiveDroppedReadAtScrape(t *testing.T) {
	c := newTestCollector(t)
	assert.Equal(t, 0.0, testutil.ToFloat64(c.MQTTLiveDroppedTotal), "an unbound collector reads 0")
	var dropped uint64
	c.BindMQTTLiveDropStats(func() uint64 { return dropped })
	dropped = 7
	assert.Equal(t, 7.0, testutil.ToFloat64(c.MQTTLiveDroppedTotal))
	assert.Contains(t, c.MQTTLiveDroppedTotal.Desc().String(), `reason="qos0_backlog"`)
}

// TestQueueUnackedWiredFromPoller checks that a known unacked depth
// is published and an unknown one creates no series.
func TestQueueUnackedWiredFromPoller(t *testing.T) {
	c := newTestCollector(t)
	p := &queuePoller{collector: c}
	p.pollOnce(fakeQueueStats{stats: []QueueStat{
		{Name: "q", VHost: "/", Ready: 5, ReadyKnown: true, Unacked: 2, UnackedKnown: true, Consumers: 1},
		{Name: "u", VHost: "/", Ready: 0, ReadyKnown: false, UnackedKnown: false},
	}}, nil)

	assert.Equal(t, 2.0, testutil.ToFloat64(c.QueueMessagesUnacked.WithLabelValues("q", "/")))
	assert.Equal(t, 7.0, testutil.ToFloat64(c.QueueMessagesTotal.WithLabelValues("q", "/")))

	// The unknown queue emits no unacked/total series.
	require.Equal(t, 1, testutil.CollectAndCount(c.QueueMessagesUnacked),
		"only the known queue has an unacked series")
	require.Equal(t, 1, testutil.CollectAndCount(c.QueueMessagesTotal))
}
