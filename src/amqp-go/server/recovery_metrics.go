package server

// recovery_metrics.go; the CLOSED label domains for the recovery, publish,
// broker families. Go cannot restrict string values, so these const blocks are
// the guard: every recorder call site passes one of these values, and the
// metrics inventory test pins the family set so a new family cannot appear
// unnoticed. No value is a queue name, connection id, user name, routing key or
// exchange name.

// Publish-refusal reasons. Unroutable is deliberately absent:
// amqp_messages_unroutable_total carries that signal.
const (
	PublishRefusedMaxLength = "x_max_length"
	// PublishRefusedUnresolved counts a publish without confirms whose outcome
	// was unavailable or unknown, so its message may or may not be stored.
	PublishRefusedUnresolved = "unresolved"
	// PublishRefusedTargetFailed counts a publish a target queue failed to
	// store for any other reason.
	PublishRefusedTargetFailed = "target_failed"
)

// Delivery requeue / drop reasons.
const (
	DeliveryRequeueWriteError   = "write_error"
	DeliveryDropConsumerRemoved = "consumer_removed"
)

// Connection close causes.
const (
	ConnectionCloseClientEOF        = "client_eof"
	ConnectionCloseProtocolError    = "protocol_error"
	ConnectionCloseHeartbeatTimeout = "heartbeat_timeout"
	ConnectionCloseForcedShutdown   = "forced_shutdown"
	ConnectionCloseReaderOverflow   = "reader_overflow"
	ConnectionCloseOversizedAck     = "oversized_ack"
	ConnectionCloseBodyStall        = "body_stall"
	ConnectionCloseHandshakeBacklog = "handshake_backlog"
	ConnectionCloseWriteError       = "write_error"
	ConnectionCloseLeaseClose       = "lease_close"
)

// Shutdown results.
const (
	ShutdownResultClean      = "clean"
	ShutdownResultForced     = "forced"
	ShutdownResultIncomplete = "incomplete"
)

// Resource-alarm resources.
const (
	AlarmResourceMemory = "memory"
	AlarmResourceDisk   = "disk"
)

// Panic components. The seven documented names plus "other" for the
// remaining per-connection goroutine names (ack-processor, confirm-flusher,
// flow-sender, lease-close, handleConnection); bounding them all to "other"
// keeps the label domain closed rather than letting goroutine names leak into
// the series.
const (
	PanicComponentReader    = "reader"
	PanicComponentProcessor = "processor"
	PanicComponentDelivery  = "delivery"
	PanicComponentForwarder = "forwarder"
	PanicComponentHeartbeat = "heartbeat"
	PanicComponentCleanup   = "cleanup"
	PanicComponentOther     = "other"
)

// panicComponent maps a per-connection goroutine name to the bounded component
// enum.
func panicComponent(where string) string {
	switch where {
	case PanicComponentReader:
		return PanicComponentReader
	case PanicComponentProcessor:
		return PanicComponentProcessor
	case PanicComponentDelivery:
		return PanicComponentDelivery
	case PanicComponentForwarder:
		return PanicComponentForwarder
	case PanicComponentHeartbeat:
		return PanicComponentHeartbeat
	case PanicComponentCleanup:
		return PanicComponentCleanup
	default:
		return PanicComponentOther
	}
}
