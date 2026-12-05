package metrics

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Label names that several families share.
const (
	labelReason = "reason"
	labelState  = "state"
	labelPath   = "path"
	labelFrom   = "from"
	labelTo     = "to"
)

// Collector holds all Prometheus metrics for the AMQP server.
//
// Cardinality: per-queue series = 4 gauges (ready, unacknowledged, total,
// consumers) times the number of queues. The
// queue poller caps per-queue series at maxQueueSeries (2000) and keeps
// publishing only the authoritative queues_total above that; segment, ring
// and dropped series carry no vhost label because the broker is not
// vhost-scoped yet (the label would be the constant "/").
type Collector struct {
	// Connection metrics
	ConnectionsTotal   prometheus.Gauge
	ConnectionsCreated prometheus.Counter
	ConnectionsClosed  prometheus.Counter

	// Channel metrics
	ChannelsTotal   prometheus.Gauge
	ChannelsCreated prometheus.Counter
	ChannelsClosed  prometheus.Counter

	// Queue metrics
	QueuesTotal          prometheus.Gauge
	QueuesDeclared       prometheus.Counter
	QueuesDeleted        prometheus.Counter
	QueueMessagesReady   *prometheus.GaugeVec
	QueueMessagesUnacked *prometheus.GaugeVec
	QueueMessagesTotal   *prometheus.GaugeVec
	QueueConsumers       *prometheus.GaugeVec
	// QueueDepthHighWater is the per-queue maximum depth (waiting + inflight)
	// since queue creation. Monotonic, so a window's
	// high-water is at least the value read at the window's end.
	QueueDepthHighWater *prometheus.GaugeVec

	// Exchange metrics
	ExchangesTotal    prometheus.Gauge
	ExchangesDeclared prometheus.Counter
	ExchangesDeleted  prometheus.Counter

	// Message metrics
	MessagesPublished      prometheus.Counter
	MessagesPublishedBytes prometheus.Counter
	MessagesDelivered      prometheus.Counter
	MessagesDeliveredBytes prometheus.Counter
	MessagesAcknowledged   prometheus.Counter
	MessagesRedelivered    prometheus.Counter
	MessagesRejected       prometheus.Counter
	MessagesUnroutable     prometheus.Counter

	// Consumer metrics
	ConsumersTotal prometheus.Gauge

	// Transaction metrics
	TransactionsStarted    prometheus.Counter
	TransactionsCommitted  prometheus.Counter
	TransactionsRolledback prometheus.Counter

	// Server metrics
	ServerUptime prometheus.Gauge

	// Latency metrics
	MessagePublishDuration  prometheus.Histogram
	MessageDeliveryDuration prometheus.Histogram

	// Disk metrics
	DiskFreeBytes  prometheus.Gauge
	DiskUsageBytes prometheus.Gauge

	// Memory metrics
	MemoryUsedBytes prometheus.Gauge
	MemoryHeapBytes prometheus.Gauge
	MemoryGCPause   prometheus.Summary

	// System resource metrics
	GoroutinesTotal     prometheus.Gauge
	FileDescriptorsOpen prometheus.Gauge

	// Error metrics
	ConnectionErrorsTotal *prometheus.CounterVec
	ChannelErrorsTotal    *prometheus.CounterVec
	MessagesDroppedTotal  *prometheus.CounterVec

	// AuthFailuresTotal counts refused authentication attempts by reason:
	// host_blocked, host_not_allowed, user_blocked, user_not_allowed,
	// rate_limited, bad_credentials, unsupported_mechanism.
	AuthFailuresTotal *prometheus.CounterVec

	// ResourceAlarmActive is 1 while the named resource alarm is tripped.
	ResourceAlarmActive *prometheus.GaugeVec

	// BuildInfo is the constant-1 build identity gauge.
	BuildInfo *prometheus.GaugeVec

	// Publish-lease metrics (amqp_publish_lease_*). The three
	// gauges are GaugeFuncs reading the bound limiter Stats at scrape time
	// (never stale); bind via BindPublishLeaseStats.
	PublishLeaseUsedBytes             prometheus.GaugeFunc
	PublishLeaseBudgetBytes           prometheus.GaugeFunc
	PublishLeaseWaiters               prometheus.GaugeFunc
	PublishLeaseWaitsTotal            prometheus.Counter
	PublishLeaseOversizedTotal        prometheus.Counter
	PublishLeaseOverbudgetClosesTotal prometheus.Counter
	PublishLeaseBodyStallClosesTotal  prometheus.Counter
	PublishLeaseLeakedTotal           prometheus.Counter
	PublishLeaseWaitSeconds           prometheus.Histogram

	// publishLeaseStats points at the binding the GaugeFunc closures read
	// (nil func → zero gauges). Set once by BindPublishLeaseStats.
	publishLeaseStats *atomic.Value

	// namespace is the Prometheus namespace ("amqp") the lazily-registered
	// amqp_management_* families reuse.
	namespace string

	// mgmt holds the amqp_management_* families once RegisterManagement runs;
	// nil until then, so every ManagementMetricsSink method is a no-op
	// and management-disabled registers nothing.
	mgmt     atomic.Pointer[managementMetrics]
	mgmtOnce sync.Once

	// mgmtRegistry is where RegisterManagement registers the management
	// families. Production leaves it at prometheus.DefaultRegisterer (the
	// telemetry registry promhttp.Handler() scrapes); a test may redirect it
	// to a private registry.
	mgmtRegistry prometheus.Registerer

	// ManagementPanics aliases the lazily-registered
	// amqp_management_panics_total{endpoint} family so tests and
	// diagnostics can read it directly. It is nil until RegisterManagement
	// runs, matching the disabled-surface contract. Production reads
	// the family through the ManagementPanic sink method, not this field.
	ManagementPanics *prometheus.CounterVec

	// --- Publisher-park instrumentation ---
	// Pacing metrics: PublisherParksTotal counts completed reader parks,
	// PublisherParkSecondsTotal sums their duration, PublisherParkDuration is
	// their histogram, and PublisherParkedCurrent is the number in progress
	// (read at scrape time via BindPublisherParkStats).
	PublisherParksTotal       prometheus.Counter
	PublisherParkSecondsTotal prometheus.Counter
	PublisherParkDuration     prometheus.Histogram
	PublisherParkedCurrent    prometheus.GaugeFunc

	// MQTTLiveDroppedTotal counts QoS 0 messages live (SSE) subscribers
	// dropped under RabbitMQ's mailbox_soft_limit rule, read at scrape time
	// via BindMQTTLiveDropStats.
	MQTTLiveDroppedTotal prometheus.CounterFunc
	mqttLiveDropStats    *atomic.Value

	publisherParkStats *atomic.Value

	// --- Broker outage telemetry (the broker families) ---

	// Publish refusal / consumer registration.
	PublishRefusedTotal         *prometheus.CounterVec
	ConsumerRegisterErrorsTotal prometheus.Counter
	DepthGateArmedTotal         prometheus.Counter
	DeliverySendErrorsTotal     prometheus.Counter
	DeliveriesRequeuedTotal     *prometheus.CounterVec
	DeliveriesDroppedTotal      *prometheus.CounterVec

	// Live gauges read at scrape time. Zero hot-path cost.
	DepthGatedCurrent   prometheus.GaugeFunc
	ReaderPausedCurrent prometheus.GaugeFunc
	// The largest pending-overflow backlog any reader has held since start.
	ReaderPendingPeakBytes prometheus.GaugeFunc
	MessagesInflight       prometheus.GaugeFunc
	// Cluster consumer sessions replaying a settlement their queue has not
	// answered, and the age of the oldest such pursuit.
	SessionsInPursuit        prometheus.GaugeFunc
	SessionPursuitOldestSecs prometheus.GaugeFunc

	// Reader-pause counter (frame-budget park).
	ReaderPausedTotal prometheus.Counter

	depthGateStats     *atomic.Value
	readerPausedStats  *atomic.Value
	readerPendingStats *atomic.Value
	inflightStats      *atomic.Value
	pursuitStats       *atomic.Value
	routeReadStats     *atomic.Value

	// Connections, shutdown, alarms, panics.
	ConnectionsClosedByCauseTotal  *prometheus.CounterVec
	ShutdownTotal                  *prometheus.CounterVec
	ShutdownDurationSeconds        prometheus.Histogram
	ShutdownConnectionsForcedTotal prometheus.Counter
	StorageCloseErrorsTotal        prometheus.Counter
	ResourceAlarmTripsTotal        *prometheus.CounterVec
	PanicsTotal                    *prometheus.CounterVec
}

// NewCollector creates a new metrics collector with all Prometheus metrics,
// registered on the default (global) registerer. It is the production
// constructor.
func NewCollector(namespace string) *Collector {
	return newCollector(prometheus.DefaultRegisterer, namespace)
}

// NewCollectorWithRegistry is the registry-injectable constructor: every family
// is registered on reg instead of the process-global default. Tests use a
// private registry so a collector can be built without the duplicate-
// registration panic and without contaminating the default gatherer. A nil reg
// falls back to prometheus.DefaultRegisterer.
func NewCollectorWithRegistry(reg prometheus.Registerer, namespace string) *Collector {
	return newCollector(reg, namespace)
}

// newCollector is the registry-injectable constructor. Production always uses
// NewCollector (the default registerer promhttp.Handler() scrapes); tests use a
// private registry so a collector can be built without the process-global
// duplicate-registration panic and without contaminating the default gatherer
// (test infrastructure for the metric inventory test).
//
// registerer must be non-nil; prometheus.DefaultRegisterer is used otherwise.
func newCollector(registerer prometheus.Registerer, namespace string) *Collector {
	if namespace == "" {
		namespace = "amqp"
	}
	if registerer == nil {
		registerer = prometheus.DefaultRegisterer
	}
	factory := promauto.With(registerer)

	// The lease GaugeFuncs read the bound limiter Stats at scrape time;
	// leaseStats is the shared cell the closures and BindPublishLeaseStats
	// both use.
	leaseStats := &atomic.Value{}

	// The publisher-park gauges read the server's accessor at scrape
	// time; publisherParkStats is the shared cell the closures and
	// BindPublisherParkStats both use.
	publisherParkStats := &atomic.Value{}
	mqttLiveDropStats := &atomic.Value{}

	// The live gauges read their bound accessor at scrape
	// time, so the hot path pays nothing.
	depthGateStats := &atomic.Value{}
	readerPausedStats := &atomic.Value{}
	readerPendingStats := &atomic.Value{}
	inflightStats := &atomic.Value{}
	pursuitStats := &atomic.Value{}
	pursuit := func(oldest bool) float64 {
		fn, ok := pursuitStats.Load().(func() (int, time.Duration))
		if !ok || fn == nil {
			return 0
		}
		n, age := fn()
		if oldest {
			return age.Seconds()
		}
		return float64(n)
	}

	// One counter per place a cluster publish can read its exchange from: the node's own
	// projection, or a fenced read of the shard leader for the reason named.
	routeReadStats := &atomic.Value{}
	for _, reason := range []string{"", "no_replica", "unseeded", "not_fresh", "floor", "missing"} {
		source, key := "fenced", reason
		if reason == "" {
			source = "local"
			key = source
		}
		factory.NewCounterFunc(prometheus.CounterOpts{
			Namespace:   namespace,
			Name:        "cluster_route_reads_total",
			Help:        "Exchange reads on the cluster publish path, by where the answer came from and why a read was fenced",
			ConstLabels: prometheus.Labels{"source": source, labelReason: reason},
		}, func() float64 {
			if fn, ok := routeReadStats.Load().(func() map[string]uint64); ok && fn != nil {
				return float64(fn()[key])
			}
			return 0
		})
	}

	c := &Collector{
		namespace:    namespace,
		mgmtRegistry: registerer,
		// Connection metrics
		ConnectionsTotal: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "connections_total",
			Help:      "Current number of active connections",
		}),
		ConnectionsCreated: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "connections_created_total",
			Help:      "Total number of connections created since server start",
		}),
		ConnectionsClosed: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "connections_closed_total",
			Help:      "Total number of connections closed since server start",
		}),

		// Channel metrics
		ChannelsTotal: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "channels_total",
			Help:      "Current number of active channels",
		}),
		ChannelsCreated: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "channels_created_total",
			Help:      "Total number of channels created since server start",
		}),
		ChannelsClosed: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "channels_closed_total",
			Help:      "Total number of channels closed since server start",
		}),

		// Queue metrics
		QueuesTotal: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "queues_total",
			Help:      "Current number of queues",
		}),
		QueuesDeclared: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "queues_declared_total",
			Help:      "Total number of queues declared since server start",
		}),
		QueuesDeleted: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "queues_deleted_total",
			Help:      "Total number of queues deleted since server start",
		}),
		QueueMessagesReady: factory.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "queue_messages_ready",
			Help:      "Number of messages ready to be delivered in queue",
		}, []string{"queue", "vhost"}),
		QueueMessagesUnacked: factory.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "queue_messages_unacknowledged",
			Help:      "Number of messages delivered but not yet acknowledged in queue",
		}, []string{"queue", "vhost"}),
		QueueMessagesTotal: factory.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "queue_messages_total",
			Help:      "Total number of messages in queue (ready + unacknowledged)",
		}, []string{"queue", "vhost"}),
		QueueConsumers: factory.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "queue_consumers",
			Help:      "Number of consumers on queue",
		}, []string{"queue", "vhost"}),
		QueueDepthHighWater: factory.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "queue_depth_high_water",
			Help:      "Maximum queue depth (waiting + inflight) observed since queue creation",
		}, []string{"queue", "vhost"}),

		// Exchange metrics
		ExchangesTotal: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "exchanges_total",
			Help:      "Current number of exchanges",
		}),
		ExchangesDeclared: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "exchanges_declared_total",
			Help:      "Total number of exchanges declared since server start",
		}),
		ExchangesDeleted: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "exchanges_deleted_total",
			Help:      "Total number of exchanges deleted since server start",
		}),

		// Message metrics
		MessagesPublished: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_published_total",
			Help:      "Total number of messages published since server start",
		}),
		MessagesPublishedBytes: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_published_bytes_total",
			Help:      "Total bytes of messages published since server start",
		}),
		MessagesDelivered: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_delivered_total",
			Help:      "Total number of messages delivered to consumers since server start",
		}),
		MessagesDeliveredBytes: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_delivered_bytes_total",
			Help:      "Total bytes of messages delivered to consumers since server start",
		}),
		MessagesAcknowledged: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_acknowledged_total",
			Help:      "Total number of messages acknowledged since server start",
		}),
		MessagesRedelivered: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_redelivered_total",
			Help:      "Total number of messages redelivered since server start",
		}),
		MessagesRejected: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_rejected_total",
			Help:      "Total number of messages rejected since server start",
		}),
		MessagesUnroutable: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_unroutable_total",
			Help:      "Total number of unroutable messages since server start",
		}),

		// Consumer metrics
		ConsumersTotal: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "consumers_total",
			Help:      "Current number of active consumers",
		}),

		// Transaction metrics
		TransactionsStarted: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "transactions_started_total",
			Help:      "Total number of transactions started since server start",
		}),
		TransactionsCommitted: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "transactions_committed_total",
			Help:      "Total number of transactions committed since server start",
		}),
		TransactionsRolledback: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "transactions_rolledback_total",
			Help:      "Total number of transactions rolled back since server start",
		}),

		// Server metrics
		ServerUptime: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "server_uptime_seconds",
			Help:      "Server uptime in seconds",
		}),

		// Latency metrics
		MessagePublishDuration: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "message_publish_duration_seconds",
			Help:      "Time taken to publish a message",
			Buckets:   prometheus.ExponentialBuckets(0.0001, 2, 15), // 0.1ms to ~3s
		}),
		MessageDeliveryDuration: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "message_delivery_duration_seconds",
			Help:      "Time taken to deliver a message to consumer",
			Buckets:   prometheus.ExponentialBuckets(0.0001, 2, 15), // 0.1ms to ~3s
		}),

		// Disk metrics
		DiskFreeBytes: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "disk_free_bytes",
			Help:      "Free disk space in data directory",
		}),
		DiskUsageBytes: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "disk_usage_bytes",
			Help:      "Total disk used by server data",
		}),

		// Memory metrics
		MemoryUsedBytes: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "memory_used_bytes",
			Help:      "Total memory used by Go runtime",
		}),
		MemoryHeapBytes: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "memory_heap_bytes",
			Help:      "Heap memory in use",
		}),
		MemoryGCPause: factory.NewSummary(prometheus.SummaryOpts{
			Namespace: namespace,
			Name:      "memory_gc_pause_seconds",
			Help:      "GC pause duration",
			Objectives: map[float64]float64{
				0.5:  0.05,  // 50th percentile with 5% error
				0.9:  0.01,  // 90th percentile with 1% error
				0.99: 0.001, // 99th percentile with 0.1% error
			},
		}),

		// System resource metrics
		GoroutinesTotal: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "goroutines_total",
			Help:      "Number of active goroutines",
		}),
		FileDescriptorsOpen: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "file_descriptors_open",
			Help:      "Number of open file descriptors",
		}),

		// Error metrics
		ConnectionErrorsTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "connection_errors_total",
			Help:      "Total number of connection errors by type",
		}, []string{"error_type"}),
		ChannelErrorsTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "channel_errors_total",
			Help:      "Total number of channel errors by type",
		}, []string{"error_type"}),
		// MessagesDroppedTotal is DEPRECATED IN PLACE. It carries
		// an UNBOUNDED queue label and has no production caller; it stays
		// registered only so removing a registered name is not a breaking change
		// for an existing dashboard. The two bounded successors carry the real
		// signal: amqp_publish_refused_total{reason} and
		// amqp_deliveries_dropped_total{reason}. Do not write it.
		MessagesDroppedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_dropped_total",
			Help:      "DEPRECATED IN PLACE: unbounded queue label, no writer. Use publish_refused_total / deliveries_dropped_total.",
		}, []string{"queue", labelReason}),

		AuthFailuresTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "auth_failures_total",
			Help:      "Total number of refused authentication attempts by reason",
		}, []string{labelReason}),

		ResourceAlarmActive: factory.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "resource_alarm_active",
			Help:      "1 while the named resource alarm (memory|disk) is tripped",
		}, []string{"resource"}),

		BuildInfo: factory.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "build_info",
			Help:      "Build identity; the value is always 1",
		}, []string{"version", "commit", "go_version"}),

		PublishLeaseUsedBytes: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "publish_lease_used_bytes",
			Help:      "Bytes of publish bodies in flight, counted against network.publishinflightbudgetbytes",
		}, func() float64 {
			if fn, ok := leaseStats.Load().(func() (int64, int64, int)); ok && fn != nil {
				used, _, _ := fn()
				return float64(used)
			}
			return 0
		}),
		PublishLeaseBudgetBytes: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "publish_lease_budget_bytes",
			Help:      "Configured budget for bytes of publish bodies in flight (network.publishinflightbudgetbytes)",
		}, func() float64 {
			if fn, ok := leaseStats.Load().(func() (int64, int64, int)); ok && fn != nil {
				_, budget, _ := fn()
				return float64(budget)
			}
			return 0
		}),
		PublishLeaseWaiters: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "publish_lease_waiters",
			Help:      "Connections currently queued for a publish lease",
		}, func() float64 {
			if fn, ok := leaseStats.Load().(func() (int64, int64, int)); ok && fn != nil {
				_, _, waiters := fn()
				return float64(waiters)
			}
			return 0
		}),
		PublishLeaseWaitsTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "publish_lease_waits_total",
			Help:      "Times a connection had to wait for room in the publish in-flight budget",
		}),
		PublishLeaseOversizedTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "publish_lease_oversized_total",
			Help:      "Publishes larger than the whole in-flight budget, admitted when nothing else was in flight",
		}),
		PublishLeaseOverbudgetClosesTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "publish_lease_overbudget_closes_total",
			Help:      "Connections closed with 506 because a nested header could not be leased",
		}),
		PublishLeaseBodyStallClosesTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "publish_lease_body_stall_closes_total",
			Help:      "Connections closed for no leased-body progress within writeTimeout",
		}),
		PublishLeaseLeakedTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "publish_lease_leaked_total",
			Help:      "Publish in-flight budget reservations reclaimed because the publish never completed normally (should stay 0)",
		}),
		PublishLeaseWaitSeconds: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "publish_lease_wait_seconds",
			Help:      "Time spent blocked waiting for a publish lease",
			Buckets:   prometheus.ExponentialBuckets(0.0001, 10, 7),
		}),

		// Publisher pacing.
		PublisherParksTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "publisher_parked_total",
			Help:      "Completed queue-depth reader parks (one = one pacing episode)",
		}),
		PublisherParkSecondsTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "publisher_park_seconds_total",
			Help:      "Total seconds the publisher reader spent parked on queue-depth backpressure",
		}),
		PublisherParkDuration: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "publisher_park_duration_seconds",
			Help:      "Duration of one queue-depth reader park",
			Buckets:   prometheus.ExponentialBuckets(0.0001, 4, 10),
		}),
		PublisherParkedCurrent: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "publisher_parked_current",
			Help:      "Queue-depth reader parks currently in progress",
		}, func() float64 {
			if fn, ok := publisherParkStats.Load().(func() (uint64, float64, int64)); ok && fn != nil {
				_, _, current := fn()
				return float64(current)
			}
			return 0
		}),
		MQTTLiveDroppedTotal: factory.NewCounterFunc(prometheus.CounterOpts{
			Namespace:   namespace,
			Name:        "mqtt_live_dropped_total",
			Help:        "QoS 0 messages dropped for live MQTT (SSE) subscribers whose socket was busy with a full backlog",
			ConstLabels: prometheus.Labels{labelReason: "qos0_backlog"},
		}, func() float64 {
			if fn, ok := mqttLiveDropStats.Load().(func() uint64); ok && fn != nil {
				return float64(fn())
			}
			return 0
		}),
		// --- Publish refusal / backpressure / delivery ---
		PublishRefusedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "publish_refused_total",
			Help:      "Publishes refused by the broker after routing, by bounded reason (x_max_length|unresolved)",
		}, []string{labelReason}),
		ConsumerRegisterErrorsTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "consumer_register_errors_total",
			Help:      "basic.consume registrations refused by the broker",
		}),
		DepthGateArmedTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "depth_gate_armed_total",
			Help:      "Times a publisher-only connection was paused because its queue was full (one per pause)",
		}),
		DeliverySendErrorsTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "delivery_send_errors_total",
			Help:      "basic.deliver batch write failures to a consumer",
		}),
		DeliveriesRequeuedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "deliveries_requeued_total",
			Help:      "Deliveries requeued after a delivery-path failure, by bounded reason (write_error)",
		}, []string{labelReason}),
		DeliveriesDroppedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "deliveries_dropped_total",
			Help:      "Deliveries dropped without requeue, by bounded reason (consumer_removed); a message-loss signal",
		}, []string{labelReason}),
		ReaderPausedTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "reader_paused_total",
			Help:      "Times a reader parked on the frame-budget hand-off",
		}),
		DepthGatedCurrent: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "depth_gated_current",
			Help:      "Connections currently gated by queue-depth reader backpressure",
		}, func() float64 {
			if fn, ok := depthGateStats.Load().(func() int64); ok && fn != nil {
				return float64(fn())
			}
			return 0
		}),
		ReaderPausedCurrent: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "reader_paused_current",
			Help:      "Readers currently parked on the frame-budget hand-off",
		}, func() float64 {
			if fn, ok := readerPausedStats.Load().(func() int64); ok && fn != nil {
				return float64(fn())
			}
			return 0
		}),
		ReaderPendingPeakBytes: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "reader_pending_peak_bytes",
			Help:      "Largest backlog any reader has buffered in its pending overflow since start, in bytes",
		}, func() float64 {
			if fn, ok := readerPendingStats.Load().(func() int64); ok && fn != nil {
				return float64(fn())
			}
			return 0
		}),
		MessagesInflight: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "messages_inflight",
			Help:      "Messages delivered but not yet settled across every queue",
		}, func() float64 {
			if fn, ok := inflightStats.Load().(func() int64); ok && fn != nil {
				return float64(fn())
			}
			return 0
		}),
		SessionsInPursuit: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "cluster_sessions_in_pursuit",
			Help:      "Cluster consumer sessions replaying a settlement their queue's leader has not answered",
		}, func() float64 { return pursuit(false) }),
		SessionPursuitOldestSecs: factory.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "cluster_session_pursuit_oldest_seconds",
			Help:      "How long the oldest cluster consumer session in pursuit has been replaying its settlement",
		}, func() float64 { return pursuit(true) }),

		// --- Connections, shutdown, alarms, panics ---
		ConnectionsClosedByCauseTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "connections_closed_by_cause_total",
			Help:      "Connections closed by bounded cause",
		}, []string{"cause"}),
		ShutdownTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "shutdown_total",
			Help:      "Broker shutdowns by bounded result (clean|forced|incomplete)",
		}, []string{"result"}),
		ShutdownDurationSeconds: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "shutdown_duration_seconds",
			Help:      "Wall-clock duration of Server.Shutdown",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 16),
		}),
		ShutdownConnectionsForcedTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "shutdown_connections_forced_total",
			Help:      "Connections told to close by broker shutdown",
		}),
		StorageCloseErrorsTotal: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "storage_close_errors_total",
			Help:      "Failures closing the storage tier during shutdown",
		}),
		ResourceAlarmTripsTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "resource_alarm_trips_total",
			Help:      "Resource alarms raised, by resource, on the clear->tripped edge",
		}, []string{"resource"}),
		PanicsTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "panics_total",
			Help:      "Recovered panics by bounded component",
		}, []string{"component"}),
	}
	c.publishLeaseStats = leaseStats
	c.publisherParkStats = publisherParkStats
	c.mqttLiveDropStats = mqttLiveDropStats
	c.depthGateStats = depthGateStats
	c.readerPausedStats = readerPausedStats
	c.readerPendingStats = readerPendingStats
	c.inflightStats = inflightStats
	c.pursuitStats = pursuitStats
	c.routeReadStats = routeReadStats
	return c
}

// RecordPublisherPark observes one completed queue-depth reader park.
func (c *Collector) RecordPublisherPark(seconds float64) {
	c.PublisherParksTotal.Inc()
	c.PublisherParkSecondsTotal.Add(seconds)
	c.PublisherParkDuration.Observe(seconds)
}

// BindPublisherParkStats binds the server's publisher-park accessor the
// amqp_publisher_parked_* gauge reads at scrape time. Diagnostic only.
func (c *Collector) BindPublisherParkStats(stats func() (count uint64, seconds float64, current int64)) {
	c.publisherParkStats.Store(stats)
}

// BindMQTTLiveDropStats binds the MQTT server's live-drop counter that
// amqp_mqtt_live_dropped_total reads at scrape time.
func (c *Collector) BindMQTTLiveDropStats(dropped func() uint64) {
	c.mqttLiveDropStats.Store(dropped)
}

// RecordPublishLeaseWait observes one completed blocking lease wait.
func (c *Collector) RecordPublishLeaseWait(seconds float64) {
	c.PublishLeaseWaitsTotal.Inc()
	c.PublishLeaseWaitSeconds.Observe(seconds)
}

// RecordPublishLeaseOversized counts one oversized (>G) lease grant.
func (c *Collector) RecordPublishLeaseOversized() { c.PublishLeaseOversizedTotal.Inc() }

// RecordPublishLeaseOverbudgetClose counts one 506 lease-budget close.
func (c *Collector) RecordPublishLeaseOverbudgetClose() { c.PublishLeaseOverbudgetClosesTotal.Inc() }

// RecordPublishLeaseBodyStallClose counts one leased-body-stall close.
func (c *Collector) RecordPublishLeaseBodyStallClose() { c.PublishLeaseBodyStallClosesTotal.Inc() }

// RecordPublishLeaseLeaked counts one lease recovered by PutPendingMessage.
func (c *Collector) RecordPublishLeaseLeaked() { c.PublishLeaseLeakedTotal.Inc() }

// BindPublishLeaseStats binds the limiter Stats function the lease GaugeFuncs
// read at scrape time, and initializes the budget gauge. Called once by the
// server when the publish limiter is created.
func (c *Collector) BindPublishLeaseStats(stats func() (used, budget int64, waiters int)) {
	c.publishLeaseStats.Store(stats)
}

// RecordAuthFailure increments the failed-authentication counter for reason.
func (c *Collector) RecordAuthFailure(reason string) {
	c.AuthFailuresTotal.WithLabelValues(reason).Inc()
}

// SetBuildInfo publishes the constant-1 build identity gauge.
func (c *Collector) SetBuildInfo(version, commit, goVersion string) {
	c.BuildInfo.WithLabelValues(version, commit, goVersion).Set(1)
}

// UpdateQueueReadyAndConsumers sets the ready and unacknowledged depths (each
// only when known) and the consumer count for one queue, plus the total when
// both depths are known. The unacked/total series are wired from the broker's
// QueueMessageCounts at poll time; a queue whose unacked depth
// is unknown emits no unacked or total series rather than a fabricated 0.
func (c *Collector) UpdateQueueReadyAndConsumers(queue, vhost string, ready int, readyKnown bool, unacked int, unackedKnown bool, consumers int) {
	labels := prometheus.Labels{"queue": queue, "vhost": vhost}
	if readyKnown {
		c.QueueMessagesReady.With(labels).Set(float64(ready))
	}
	if unackedKnown {
		c.QueueMessagesUnacked.With(labels).Set(float64(unacked))
	}
	if readyKnown && unackedKnown {
		c.QueueMessagesTotal.With(labels).Set(float64(ready + unacked))
	}
	c.QueueConsumers.With(labels).Set(float64(consumers))
}

// RecordConnectionCreated increments connection creation counter and total
func (c *Collector) RecordConnectionCreated() {
	c.ConnectionsCreated.Inc()
	c.ConnectionsTotal.Inc()
}

// RecordConnectionClosed increments connection close counter and decrements total
func (c *Collector) RecordConnectionClosed() {
	c.ConnectionsClosed.Inc()
	c.ConnectionsTotal.Dec()
}

// RecordChannelCreated increments channel creation counter and total
func (c *Collector) RecordChannelCreated() {
	c.ChannelsCreated.Inc()
	c.ChannelsTotal.Inc()
}

// RecordChannelClosed increments channel close counter and decrements total
func (c *Collector) RecordChannelClosed() {
	c.ChannelsClosed.Inc()
	c.ChannelsTotal.Dec()
}

// RecordQueueDeclared increments queue declaration counter and total
func (c *Collector) RecordQueueDeclared() {
	c.QueuesDeclared.Inc()
	c.QueuesTotal.Inc()
}

// RecordQueueDeleted increments queue deletion counter and decrements total
func (c *Collector) RecordQueueDeleted() {
	c.QueuesDeleted.Inc()
	c.QueuesTotal.Dec()
}

// RecordExchangeDeclared increments exchange declaration counter and total
func (c *Collector) RecordExchangeDeclared() {
	c.ExchangesDeclared.Inc()
	c.ExchangesTotal.Inc()
}

// RecordExchangeDeleted increments exchange deletion counter and decrements total
func (c *Collector) RecordExchangeDeleted() {
	c.ExchangesDeleted.Inc()
	c.ExchangesTotal.Dec()
}

// RecordMessagePublished records a published message
func (c *Collector) RecordMessagePublished(size int) {
	c.MessagesPublished.Inc()
	c.MessagesPublishedBytes.Add(float64(size))
}

// RecordMessageDelivered records a delivered message
func (c *Collector) RecordMessageDelivered(size int) {
	c.MessagesDelivered.Inc()
	c.MessagesDeliveredBytes.Add(float64(size))
}

// RecordMessageAcknowledged records an acknowledged message
func (c *Collector) RecordMessageAcknowledged() {
	c.MessagesAcknowledged.Inc()
}

// RecordMessagesAcknowledged records n messages settled by one cumulative
// (multiple=true) basic.ack. Add(0) is a no-op, so a cumulative ack that
// settles nothing is counted as zero rather than one.
func (c *Collector) RecordMessagesAcknowledged(n int) {
	c.MessagesAcknowledged.Add(float64(n))
}

// RecordMessageRedelivered records a redelivered message
func (c *Collector) RecordMessageRedelivered() {
	c.MessagesRedelivered.Inc()
}

// RecordMessageRejected records a rejected message
func (c *Collector) RecordMessageRejected() {
	c.MessagesRejected.Inc()
}

// RecordMessagesRejected records n messages settled by one cumulative
// (multiple=true) basic.nack.
func (c *Collector) RecordMessagesRejected(n int) {
	c.MessagesRejected.Add(float64(n))
}

// RecordMessageUnroutable records an unroutable message
func (c *Collector) RecordMessageUnroutable() {
	c.MessagesUnroutable.Inc()
}

// UpdateQueueMetrics updates all metrics for a specific queue
func (c *Collector) UpdateQueueMetrics(queueName, vhost string, ready, unacked, consumers int) {
	labels := prometheus.Labels{"queue": queueName, "vhost": vhost}
	c.QueueMessagesReady.With(labels).Set(float64(ready))
	c.QueueMessagesUnacked.With(labels).Set(float64(unacked))
	c.QueueMessagesTotal.With(labels).Set(float64(ready + unacked))
	c.QueueConsumers.With(labels).Set(float64(consumers))
}

// DeleteQueueMetrics removes every per-queue series for a deleted queue.
//
// The poller reads this as the reclamation point when a queue vanishes.
func (c *Collector) DeleteQueueMetrics(queueName, vhost string) {
	labels := prometheus.Labels{"queue": queueName, "vhost": vhost}
	c.QueueMessagesReady.Delete(labels)
	c.QueueMessagesUnacked.Delete(labels)
	c.QueueMessagesTotal.Delete(labels)
	c.QueueConsumers.Delete(labels)
	c.QueueDepthHighWater.Delete(labels)
}

// SetConsumersTotal sets the total number of consumers
func (c *Collector) SetConsumersTotal(count int) {
	c.ConsumersTotal.Set(float64(count))
}

// RecordTransactionStarted increments transaction started counter
func (c *Collector) RecordTransactionStarted() {
	c.TransactionsStarted.Inc()
}

// RecordTransactionCommitted increments transaction committed counter
func (c *Collector) RecordTransactionCommitted() {
	c.TransactionsCommitted.Inc()
}

// RecordTransactionRolledback increments transaction rolled back counter
func (c *Collector) RecordTransactionRolledback() {
	c.TransactionsRolledback.Inc()
}

// UpdateServerUptime updates the server uptime metric
func (c *Collector) UpdateServerUptime(seconds float64) {
	c.ServerUptime.Set(seconds)
}

// RecordPublishLatency records the time taken to publish a message
func (c *Collector) RecordPublishLatency(duration float64) {
	c.MessagePublishDuration.Observe(duration)
}

// RecordDeliveryLatency records the time taken to deliver a message
func (c *Collector) RecordDeliveryLatency(duration float64) {
	c.MessageDeliveryDuration.Observe(duration)
}

// UpdateDiskMetrics updates disk usage metrics
func (c *Collector) UpdateDiskMetrics(freeBytes, usedBytes float64) {
	c.DiskFreeBytes.Set(freeBytes)
	c.DiskUsageBytes.Set(usedBytes)
}

// UpdateMemoryMetrics updates memory usage metrics
func (c *Collector) UpdateMemoryMetrics(usedBytes, heapBytes float64) {
	c.MemoryUsedBytes.Set(usedBytes)
	c.MemoryHeapBytes.Set(heapBytes)
}

// RecordGCPause records a GC pause duration
func (c *Collector) RecordGCPause(duration float64) {
	c.MemoryGCPause.Observe(duration)
}

// UpdateGoroutines updates the goroutine count
func (c *Collector) UpdateGoroutines(count float64) {
	c.GoroutinesTotal.Set(count)
}

// UpdateFileDescriptors updates the file descriptor count
func (c *Collector) UpdateFileDescriptors(count float64) {
	c.FileDescriptorsOpen.Set(count)
}

// RecordConnectionError records a connection error
func (c *Collector) RecordConnectionError(errorType string) {
	c.ConnectionErrorsTotal.With(prometheus.Labels{"error_type": errorType}).Inc()
}

// RecordChannelError records a channel error
func (c *Collector) RecordChannelError(errorType string) {
	c.ChannelErrorsTotal.With(prometheus.Labels{"error_type": errorType}).Inc()
}

// RecordMessageDropped records a dropped message
func (c *Collector) RecordMessageDropped(queueName, reason string) {
	labels := prometheus.Labels{"queue": queueName, labelReason: reason}
	c.MessagesDroppedTotal.With(labels).Inc()
}
