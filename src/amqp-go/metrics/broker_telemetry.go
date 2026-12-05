package metrics

import "time"

// broker_telemetry.go; the broker outage families.
//
// Every label domain is a CLOSED enum (the caller passes one of the bounded
// const strings declared in server/recovery_metrics.go and server/metrics.go);
// no family carries a queue name, connection id, user name, routing key or
// exchange name. The live gauges (depth_gated_current, reader_paused_current,
// reader_pending_peak_bytes, messages_inflight) are GaugeFuncs over accessors the
// server binds once, so the publish/deliver hot path pays nothing.

// --- Publish / back-pressure / delivery ---

// RecordPublishRefused counts one publish refused after routing by bounded
// reason (x_max_length|unresolved). Unroutable is deliberately NOT re-counted
// here; amqp_messages_unroutable_total carries that signal.
func (c *Collector) RecordPublishRefused(reason string) {
	c.PublishRefusedTotal.WithLabelValues(reason).Inc()
}

// RecordConsumerRegisterError counts one refused basic.consume registration.
func (c *Collector) RecordConsumerRegisterError() { c.ConsumerRegisterErrorsTotal.Inc() }

// RecordDepthGateArmed counts one queue-depth reader gate armed.
func (c *Collector) RecordDepthGateArmed() { c.DepthGateArmedTotal.Inc() }

// RecordDeliverySendError counts one failed basic.deliver batch write.
func (c *Collector) RecordDeliverySendError() { c.DeliverySendErrorsTotal.Inc() }

// RecordDeliveriesRequeued counts n deliveries requeued after a delivery-path
// failure, by bounded reason (write_error).
func (c *Collector) RecordDeliveriesRequeued(reason string, n int) {
	if n <= 0 {
		return
	}
	c.DeliveriesRequeuedTotal.WithLabelValues(reason).Add(float64(n))
}

// RecordDeliveriesDropped counts n deliveries dropped without requeue, by
// bounded reason (consumer_removed). This is the silent message-loss signal.
func (c *Collector) RecordDeliveriesDropped(reason string, n int) {
	if n <= 0 {
		return
	}
	c.DeliveriesDroppedTotal.WithLabelValues(reason).Add(float64(n))
}

// RecordReaderPaused counts one reader park on the frame-budget hand-off.
func (c *Collector) RecordReaderPaused() { c.ReaderPausedTotal.Inc() }

// --- Connections / shutdown / alarms / panics ---

// RecordConnectionClosedByCause counts one connection close by bounded cause.
func (c *Collector) RecordConnectionClosedByCause(cause string) {
	c.ConnectionsClosedByCauseTotal.WithLabelValues(cause).Inc()
}

// RecordShutdown counts one broker shutdown by bounded result
// (clean|forced|incomplete) and observes its duration.
func (c *Collector) RecordShutdown(result string, seconds float64) {
	c.ShutdownTotal.WithLabelValues(result).Inc()
	c.ShutdownDurationSeconds.Observe(seconds)
}

// RecordShutdownConnectionForced counts one connection told to close by
// broker shutdown.
func (c *Collector) RecordShutdownConnectionForced() {
	c.ShutdownConnectionsForcedTotal.Inc()
}

// RecordStorageCloseError counts one failure closing the storage tier.
func (c *Collector) RecordStorageCloseError() { c.StorageCloseErrorsTotal.Inc() }

// RecordResourceAlarmTrip counts one resource alarm raised (0 -> non-zero edge)
// by bounded resource (memory|disk).
func (c *Collector) RecordResourceAlarmTrip(resource string) {
	c.ResourceAlarmTripsTotal.WithLabelValues(resource).Inc()
}

// RecordPanic counts one recovered panic by bounded component.
func (c *Collector) RecordPanic(component string) {
	c.PanicsTotal.WithLabelValues(component).Inc()
}

// --- live gauge binders ---

// BindDepthGateStats binds the accessor the amqp_depth_gated_current gauge
// reads at scrape time. Called once by the server builder.
func (c *Collector) BindDepthGateStats(stats func() int64) { c.depthGateStats.Store(stats) }

// BindReaderPausedStats binds the accessor the amqp_reader_paused_current gauge
// reads at scrape time. Called once by the server builder.
func (c *Collector) BindReaderPausedStats(stats func() int64) { c.readerPausedStats.Store(stats) }

// BindReaderPendingStats binds the accessor the amqp_reader_pending_peak_bytes
// gauge reads at scrape time. Called once by the server builder.
func (c *Collector) BindReaderPendingStats(stats func() int64) { c.readerPendingStats.Store(stats) }

// BindMessagesInflightStats binds the accessor the amqp_messages_inflight gauge
// reads at scrape time. Called once by the server builder.
func (c *Collector) BindMessagesInflightStats(stats func() int64) { c.inflightStats.Store(stats) }

// BindSessionPursuitStats binds the accessor the amqp_cluster_sessions_in_pursuit
// and amqp_cluster_session_pursuit_oldest_seconds gauges read at scrape time.
// Called once by the server builder for a cluster broker.
func (c *Collector) BindSessionPursuitStats(stats func() (int, time.Duration)) {
	c.pursuitStats.Store(stats)
}

// BindRouteReadStats binds the accessor the amqp_cluster_route_reads_total counters read at
// scrape time: counts keyed "local" or by the reason a read was fenced. Called once by the
// server builder for a cluster broker.
func (c *Collector) BindRouteReadStats(stats func() map[string]uint64) { c.routeReadStats.Store(stats) }
