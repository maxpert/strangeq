package interfaces

// NetworkConfig holds network-related configuration
type NetworkConfig struct {
	// Address to bind the server to
	Address string

	// Port to listen on
	Port int

	// Maximum number of connections
	MaxConnections int

	// Heartbeat interval in milliseconds
	HeartbeatIntervalMS int64

	// TCP keepalive settings
	TCPKeepAlive           bool
	TCPKeepAliveIntervalMS int64 // TCP keepalive interval in milliseconds

	// Socket buffer sizes. Applied as SO_RCVBUF / SO_SNDBUF on accepted
	// TCP connections (TLS is unwrapped to its underlying socket). Default 0
	// each, which leaves the OS default and its autotuning in place, as
	// RabbitMQ's sndbuf/recbuf ("Default value is automatically tuned by the
	// OS", https://www.rabbitmq.com/docs/networking). A positive value pins the
	// buffer: on Linux that locks it and turns receive autotuning off for the
	// socket.
	ReadBufferSize  int
	WriteBufferSize int

	// ReadCoalesceBufferSize is the size (bytes) of the per-connection
	// bufio.Reader that coalesces frame reads. Larger buffers amortize
	// more frames per read syscall at the cost of per-connection memory.
	// Default: 65536 (64 KiB). <=0 falls back to the default.
	ReadCoalesceBufferSize int

	// ReaderOverflowFlowBytes is the per-connection reader-overflow backlog (in
	// bytes of buffered inbound frames) at which the server asserts
	// channel.flow(active=false) to the client, asking it to pause publishing.
	// The reader keeps draining the socket (so acks keep flowing) while the
	// backlog persists, and resumes with channel.flow(active=true) once it fully
	// drains. Best-effort: a client that ignores flow keeps growing the backlog
	// until the hard cap. Default: 8 MiB. 0 disables the flow signal.
	ReaderOverflowFlowBytes int64

	// ReaderOverflowHardCapBytes is the hard per-connection cap on the
	// reader-overflow backlog. When the buffered inbound frame bytes exceed it,
	// the connection is closed (DoS / runaway-publisher protection) rather than
	// growing memory without bound. Must exceed ReaderOverflowFlowBytes.
	// Default: 96 MiB. With the frame budget of one publish batch ahead of
	// it on a single process-durability node, a connection buffers about
	// 97 MiB before the close, as it did when the frame budget was 32 MiB and
	// this cap 64 MiB; with 16 batches ahead (a quorum node, or a lone flush or barrier node), about 112 MiB.
	// 0 disables the cap (unbounded, not recommended).
	ReaderOverflowHardCapBytes int64

	// ReaderBackpressureProbeMS bounds how long the reader blocks handing a
	// buffered frame to a full FrameQueue before it breaks out to read exactly
	// one more frame off the socket. While backlogged the reader blocks
	// on the FrameQueue hand-off rather than reading more publishes, not reading
	// IS the TCP backpressure that paces the producer to the consumer's drain
	// rate. The probe interval keeps acks and control frames trapped behind a
	// flood on a shared connection flowing (read within one interval), preventing
	// the ack-starvation / consume-staleness deadlocks. Smaller = more responsive
	// ack draining under sustained backpressure at the cost of more wakeups.
	// Default: 5 ms. <=0 falls back to the default.
	ReaderBackpressureProbeMS int64

	// PublishInflightBudgetBytes bounds DECLARED publish body
	// bytes (plus fixed framing) in flight between the content-header read
	// and durability/return/teardown, the header-time fair publish lease G.
	// It covers exactly that one quantity; the per-connection frame budget,
	// reader overflow cap, queue-resident messages, and tx staging are bounded
	// separately. 0 → the default (256 MiB); −1 → disabled; any other value
	// must be ≥ 1 MiB.
	PublishInflightBudgetBytes int64
}

// Accepted values of StorageConfig.Durability; the single user-facing
// durability option. Each names the crash class a confirmed message is
// guaranteed to survive on darwin; on Linux and every non-darwin platform
// barrier and flush both fdatasync per confirmed message (which already flushes
// the drive cache), so barrier vs flush is inert there.
const (
	// DurabilityProcess confirms after journal writes reach the kernel. Only
	// single-node local mode (without cluster.id) permits it: process kills are
	// recoverable while the kernel stays alive; OS crashes and power loss are
	// outside its guarantee. Peer activation permanently upgrades the journal
	// to full durability.
	DurabilityProcess = "process"

	// DurabilityBarrier is the default: fcntl(F_BARRIERFSYNC) on macOS. A
	// confirmed message survives a process kill and an OS crash; a sudden
	// power loss can still lose the most recent confirmed messages the drive
	// accepted but had not written from its volatile cache.
	DurabilityBarrier = "barrier"

	// DurabilityFlush is the full drive-cache flush: fcntl(F_FULLFSYNC) on
	// macOS, so confirmed messages also survive power loss.
	DurabilityFlush = "flush"
)

// StorageConfig holds storage-related configuration.
type StorageConfig struct {
	// Path is the directory where all persistent data is stored.
	Path string

	// Durability is the single user-facing durability option. It is one of
	// DurabilityProcess (single-node local mode only), DurabilityBarrier
	// (the default when the key is absent or ""), or DurabilityFlush:
	//
	//   process - local journal writes survive a process kill while the kernel
	//             remains alive; no OS-crash or power-loss guarantee.
	//   barrier - fcntl(F_BARRIERFSYNC) on macOS: a confirmed message survives
	//             a process kill and an OS crash; a power loss may still lose
	//             the drive-cache tail.
	//   flush   - fcntl(F_FULLFSYNC) on macOS: confirmed messages also survive
	//             power loss.
	//
	// Any value other than those above is rejected by Validate.
	Durability string
}

// SecurityConfig holds security-related configuration
type SecurityConfig struct {
	// TLS settings
	TLSEnabled  bool
	TLSCertFile string
	TLSKeyFile  string
	TLSCAFile   string

	// Authentication settings
	AuthenticationEnabled  bool
	AuthenticationBackend  string // "file", "ldap", "database", etc.
	AuthenticationConfig   map[string]interface{}
	AuthenticationFilePath string   // Path to auth file for file backend
	AuthMechanisms         []string // Enabled SASL mechanisms (PLAIN, ANONYMOUS, etc.)

	// Authorization settings
	AuthorizationEnabled bool
	DefaultVHost         string

	// Access control
	AllowedUsers []string
	BlockedUsers []string
	AllowedHosts []string
	BlockedHosts []string

	// AuthFailureLimit is the per-peer failed-authentication budget (default
	// 5). A peer that exhausts it is refused by access policy BEFORE bcrypt
	// runs, so credential guessing costs the broker no CPU. 0 disables the
	// limiter. Peers are keyed per IPv4 address and per IPv6 /64.
	AuthFailureLimit int

	// AuthFailureWindowMS is the refill window for AuthFailureLimit in
	// milliseconds (default 60000). The bucket refills continuously: limit
	// tokens per window.
	AuthFailureWindowMS int64
}

// TelemetryConfig configures the optional Prometheus/health HTTP endpoint.
type TelemetryConfig struct {
	Enabled bool   // default false
	Address string // default "127.0.0.1" (loopback only)
	Port    int    // default 9419
	// PprofEnabled registers /debug/pprof/* and enables mutex/block
	// profiling. Off by default: heap and goroutine dumps are
	// unauthenticated and can leak message metadata.
	PprofEnabled bool
	// StageSample traces one message in StageSample through the pipeline's
	// stages (/debug/stages); 0 turns stage tracing off. Default 64.
	StageSample int
}

// MQTTConfig configures the optional MQTT 3.1.1 / 5.0 TCP/TLS broker listener
// and its dedicated WebSocket + HTTP/SSE data-plane listener.
type MQTTConfig struct {
	Enabled       bool   `json:"enabled"`         // default false
	BridgeEnabled bool   `json:"bridge_enabled"`  // default false; requires Enabled
	Address       string `json:"address"`         // default "127.0.0.1:1883"
	MaxPacketSize int    `json:"max_packet_size"` // default 16 MiB
	TLSEnabled    bool   `json:"tls_enabled"`     // default false
	TLSCertFile   string `json:"tls_cert_file"`
	TLSKeyFile    string `json:"tls_key_file"`
	WSEnabled     bool   `json:"ws_enabled"` // default false
	WSAddress     string `json:"ws_address"` // default "127.0.0.1:8083"
	// Prefetch is RabbitMQ's mqtt.prefetch: the most QoS 1 PUBLISH packets a
	// session's queue has delivered and not yet had acknowledged. A client's
	// MQTT 5 Receive Maximum lowers it. Default 16 (RabbitMQ: 10); at most
	// 2000, the consumer credit cap AMQP prefetch is clamped to.
	Prefetch int `json:"prefetch"`
}

// ManagementConfig configures the management (control-plane) HTTP surface.
// The zero value is the safe default: DISABLED, loopback
// bind, broker-auth inherited, mutations refused. Every key is deniable,
// there is deliberately no capability-requirement knob.
//
// Canonical keys: management.{enabled,address,port,node_name,authentication,
// allow_unauthenticated,allow_unauthenticated_mutations,allow_connection_close,
// admin_users,trusted_proxies,basic.*,tls.*,cors.*,session.*,limits.*,
// rate_limits.*,definitions.*,async.*,get.*,audit.*}
type ManagementConfig struct {
	Enabled        bool   `json:"enabled"`        // default false
	Address        string `json:"address"`        // default "127.0.0.1"
	Port           int    `json:"port"`           // default 15672
	NodeName       string `json:"node_name"`      // "" -> "amqp-go@"+hostname
	Authentication string `json:"authentication"` // inherit|basic|none

	AllowUnauthenticated          bool `json:"allow_unauthenticated"`
	AllowUnauthenticatedMutations bool `json:"allow_unauthenticated_mutations"`
	AllowConnectionClose          bool `json:"allow_connection_close"`

	AdminUsers     []string `json:"admin_users"`
	TrustedProxies []string `json:"trusted_proxies"` // CIDRs

	Basic ManagementBasicConfig `json:"basic"`
	TLS   ManagementTLSConfig   `json:"tls"`
	CORS  ManagementCORSConfig  `json:"cors"`

	Session     ManagementSessionConfig     `json:"session"`
	Limits      ManagementLimitsConfig      `json:"limits"`
	RateLimits  ManagementRateLimitsConfig  `json:"rate_limits"`
	Definitions ManagementDefinitionsConfig `json:"definitions"`
	Async       ManagementAsyncConfig       `json:"async"`
	Get         ManagementGetConfig         `json:"get"`
	Audit       ManagementAuditConfig       `json:"audit"`
}

// ManagementBasicConfig is management.basic.*.
type ManagementBasicConfig struct {
	Username     string `json:"username"`
	PasswordHash string `json:"password_hash"`
	Admin        bool   `json:"admin"`
}

// ManagementTLSConfig is management.tls.*. mTLS identity mapping is deferred,
// so a CA file is accepted but client-certificate authentication is
// refused until a mapping exists (secure default).
type ManagementTLSConfig struct {
	Enabled  bool   `json:"enabled"`
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
	CAFile   string `json:"ca_file"`
}

// ManagementCORSConfig is management.cors.*. Empty means CORS is off.
type ManagementCORSConfig struct {
	AllowedOrigins []string `json:"allowed_origins"`
}

// ManagementSessionConfig is management.session.*.
type ManagementSessionConfig struct {
	IdleTimeoutSeconds int `json:"idle_timeout_seconds"` // default 28800
	MaxSessions        int `json:"max_sessions"`         // default 1024
}

// ManagementLimitsConfig is management.limits.*.
type ManagementLimitsConfig struct {
	MaxPageSize           int `json:"max_page_size"` // default 500
	RequestTimeoutSeconds int `json:"request_timeout_seconds"`
	MaxInFlight           int `json:"max_in_flight"` // default 64
	MaxBodyBytes          int `json:"max_body_bytes"`
	MaxImportBodyBytes    int `json:"max_import_body_bytes"`
	MaxResponseBytes      int `json:"max_response_bytes"` // default 4 MiB
	MaxNameBytes          int `json:"max_name_bytes"`     // default 256
}

// ManagementRateLimitsConfig is management.rate_limits.*.
// Zero means unlimited.
type ManagementRateLimitsConfig struct {
	Publish                  int `json:"publish"`
	Get                      int `json:"get"`
	Purge                    int `json:"purge"`
	Declare                  int `json:"declare"`
	DefinitionsImportSeconds int `json:"definitions_import_seconds"`
}

// ManagementDefinitionsConfig is management.definitions.*.
type ManagementDefinitionsConfig struct {
	MaxQueues    int `json:"max_queues"`
	MaxExchanges int `json:"max_exchanges"`
	MaxBindings  int `json:"max_bindings"`
}

// ManagementAsyncConfig is management.async.*.
type ManagementAsyncConfig struct {
	MessageThreshold    int `json:"message_threshold"` // default 10000
	EntityThreshold     int `json:"entity_threshold"`  // default 1000
	MaxJobs             int `json:"max_jobs"`          // default 128
	JobRetentionSeconds int `json:"job_retention_seconds"`
}

// ManagementGetConfig is management.get.*.
type ManagementGetConfig struct {
	MaxCount int `json:"max_count"` // default 100
}

// ManagementAuditConfig is management.audit.*.
type ManagementAuditConfig struct {
	Logfile string `json:"logfile"`
}

// ResourceAlarmConfig configures the RabbitMQ-style resource alarms:
// when the broker process is low on memory or the storage disk is low on free
// space, publishers are throttled (connection.blocked is emitted to opted-in
// clients and their readers are paused for TCP backpressure) until the pressure
// clears. These fields are named distinctly from the Security.Blocked* auth
// allow/deny lists, which are unrelated.
//
// The alarms always run, as RabbitMQ's do: there is no switch to turn them
// off. Thresholds default to RabbitMQ's own defaults.
type ResourceAlarmConfig struct {
	// MemoryHighWatermark is the fraction of total memory above which process
	// RSS trips the memory alarm, RabbitMQ's vm_memory_high_watermark.relative.
	// Default 0.6, RabbitMQ's default. Values above 1.0 are capped at 1.0. A
	// value <= 0 raises the memory alarm at the first check and holds it, which
	// blocks all publishing, as RabbitMQ documents for a watermark of 0.
	//
	// Total memory is TotalMemoryAvailableOverride when set, otherwise the
	// smaller of the cgroup memory limit and machine RAM. RabbitMQ reads only
	// machine RAM (MemTotal); StrangeQ also honours the cgroup limit so a
	// container's broker alarms before the kernel OOM-kills it. This is a
	// deliberate divergence and a strict superset: with no cgroup limit, or
	// with the absolute form set, the threshold is RabbitMQ's. When total
	// memory cannot be read, RabbitMQ assumes 1 GiB and so does StrangeQ; the
	// Go runtime memory limit is then not tied to the alarm.
	MemoryHighWatermark float64 `json:"memory_high_watermark"`

	// MemoryHighWatermarkAbsolute is the alarm threshold as a size, RabbitMQ's
	// vm_memory_high_watermark.absolute: a byte count or a string such as
	// "1228MiB" or "2GB" (see InformationUnit). When set it replaces the
	// relative form, capped at total memory when total memory is known, as
	// RabbitMQ's interpret_limit does. Default unset; 0 raises the memory alarm
	// at the first check and holds it, as RabbitMQ does.
	MemoryHighWatermarkAbsolute *InformationUnit `json:"memory_high_watermark_absolute"`

	// TotalMemoryAvailableOverride replaces detected total memory, RabbitMQ's
	// total_memory_available_override_value. Default 0 (detect).
	TotalMemoryAvailableOverride InformationUnit `json:"total_memory_available_override"`

	// DiskFreeLimitBytes is the free-space floor (in bytes) on the storage disk
	// below which the disk alarm trips, the disk_free_limit equivalent.
	// Default 50000000, RabbitMQ's disk_free_limit default (deps/rabbit/Makefile,
	// {disk_free_limit, 50000000}). The alarm trips when free space is below the
	// floor (rabbit_disk_monitor: CurrentFree < Limit), so 0 never trips.
	DiskFreeLimitBytes int64 `json:"disk_free_limit_bytes"`

	// Hysteresis is an optional fractional margin between the set and clear
	// thresholds. The memory alarm clears when RSS falls to
	// threshold*(1-Hysteresis); the disk alarm clears when free space rises to
	// DiskFreeLimitBytes*(1+Hysteresis). Default 0: RabbitMQ has no hysteresis
	// and sets and clears on the same threshold (vm_memory_monitor
	// internal_update).
	Hysteresis float64 `json:"hysteresis"`

	// CheckIntervalMS is the alarm monitor's sampling cadence in milliseconds.
	// Default 1000, RabbitMQ's memory check interval. A value <= 0 falls back
	// to the default.
	CheckIntervalMS int64 `json:"check_interval_ms"`
}

// ServerConfig holds server information configuration
type ServerConfig struct {
	// Server identification
	Name      string
	Version   string
	Product   string
	Platform  string
	Copyright string

	// Operational settings
	LogLevel  string
	LogFile   string
	PidFile   string
	Daemonize bool

	// Performance settings
	MaxChannelsPerConnection int
	MaxFrameSize             int
	MaxMessageSize           int64

	// MaxQueues caps the number of queues (all kinds: durable, transient,
	// exclusive, auto-delete, server-named). 0 = unlimited.
	MaxQueues int
	// MaxExchanges caps the number of user-declared exchanges; the default
	// exchange and amq.* are not counted. 0 = unlimited.
	MaxExchanges int

	// Timeouts and intervals (in milliseconds)
	CleanupIntervalMS int64 // Background cleanup interval
}

// EngineConfig holds consumer delivery tuning parameters.
type EngineConfig struct {
	// ConsumerSelectTimeoutMS is how long to wait when no messages available (milliseconds)
	// Longer = less CPU spinning, higher latency when messages arrive
	// Shorter = lower latency, more CPU usage
	// Default: 1 (500 microseconds rounded up to 1ms)
	ConsumerSelectTimeoutMS int64 `json:"consumer_select_timeout_ms"`

	// ConsumerMaxBatchSize is max messages to deliver per consumer per poll
	// Larger = better throughput, potential unfairness between consumers
	// Smaller = better fairness, lower throughput
	// Default: 100
	ConsumerMaxBatchSize int `json:"consumer_max_batch_size"`
}
