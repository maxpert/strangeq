package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/transaction"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// ServerBuilder provides a fluent API for building AMQP servers
type ServerBuilder struct {
	config        *config.AMQPConfig
	logger        interfaces.Logger
	broker        UnifiedBroker
	authenticator interfaces.Authenticator
	metrics       MetricsCollector
	management    ManagementSurface
}

// ManagementSurface is a control-plane HTTP surface the builder can start and
// stop. management.Server implements it; the server package does not import
// management (no cycle). The builder stores it on the Server but does NOT
// Start it; the caller starts it after Build, exactly as telemetry does
// today. Shutdown stops it before storage closes.
type ManagementSurface interface {
	// Start binds the listener and begins serving. It returns the bind error
	// synchronously so a bad address surfaces before the broker is up.
	Start() error
	// Addr returns the bound address, or nil before a successful Start.
	Addr() net.Addr
	// Shutdown stops the surface gracefully.
	Shutdown(ctx context.Context) error
}

// WithManagement attaches a management (control-plane) surface. When it is
// never called the Server has no management surface and pays nothing for it.
func (b *ServerBuilder) WithManagement(m ManagementSurface) *ServerBuilder {
	b.management = m
	return b
}

// SetManagement attaches (or replaces) the control-plane surface on an already
// built Server. cmd/amqp-server uses it because the management surface needs
// the built Server (it reads the broker for its entity snapshot); embedders
// that construct the surface before Build use WithManagement instead. Either
// way Server.Shutdown stops the surface first.
func (s *Server) SetManagement(m ManagementSurface) { s.management = m }

// NewServerBuilder creates a new server builder with default configuration
func NewServerBuilder() *ServerBuilder {
	return &ServerBuilder{
		config:        config.DefaultConfig(),
		logger:        nil,
		broker:        nil,
		authenticator: nil,
	}
}

// NewServerBuilderWithConfig creates a server builder with the given configuration
func NewServerBuilderWithConfig(cfg *config.AMQPConfig) *ServerBuilder {
	return &ServerBuilder{
		config:        cfg,
		logger:        nil,
		broker:        nil,
		authenticator: nil,
	}
}

// WithConfig sets the server configuration
func (b *ServerBuilder) WithConfig(config *config.AMQPConfig) *ServerBuilder {
	b.config = config
	return b
}

// WithAddress sets the server address
func (b *ServerBuilder) WithAddress(address string) *ServerBuilder {
	b.config.Network.Address = address
	return b
}

// WithPort sets the server port
func (b *ServerBuilder) WithPort(port int) *ServerBuilder {
	b.config.Network.Port = port
	return b
}

// WithZapLogger creates a logger using zap with the specified level
func (b *ServerBuilder) WithZapLogger(level string) *ServerBuilder {
	var zapConfig zap.Config

	switch level {
	case "debug":
		zapConfig = zap.NewDevelopmentConfig()
	case "info", "warn", "error":
		zapConfig = zap.NewProductionConfig()
		zapConfig.Level = parseZapLevel(level)
	default:
		zapConfig = zap.NewProductionConfig()
	}

	logger, err := zapConfig.Build()
	if err != nil {
		// Fallback to a basic logger if configuration fails
		logger, _ = zap.NewProduction()
	}

	b.logger = &ZapLoggerAdapter{logger: logger}
	return b
}

// WithMetrics sets a custom metrics collector implementation
func (b *ServerBuilder) WithMetrics(metrics MetricsCollector) *ServerBuilder {
	b.metrics = metrics
	return b
}

// WithUnifiedBroker sets a custom unified broker implementation
func (b *ServerBuilder) WithUnifiedBroker(unifiedBroker UnifiedBroker) *ServerBuilder {
	b.broker = unifiedBroker
	return b
}

// WithAuthenticator sets a custom authenticator implementation
func (b *ServerBuilder) WithAuthenticator(auth interfaces.Authenticator) *ServerBuilder {
	b.authenticator = auth
	return b
}

// WithFileAuthentication enables file-based authentication
func (b *ServerBuilder) WithFileAuthentication(userFile string) *ServerBuilder {
	b.config.Security.AuthenticationEnabled = true
	b.config.Security.AuthenticationBackend = "file"
	b.config.Security.AuthenticationFilePath = userFile
	if b.config.Security.AuthenticationConfig == nil {
		b.config.Security.AuthenticationConfig = make(map[string]interface{})
	}
	b.config.Security.AuthenticationConfig["user_file"] = userFile
	return b
}

// WithTLS enables TLS with the specified certificate and key files
func (b *ServerBuilder) WithTLS(certFile, keyFile string) *ServerBuilder {
	b.config.Security.TLSEnabled = true
	b.config.Security.TLSCertFile = certFile
	b.config.Security.TLSKeyFile = keyFile
	return b
}

// WithTLSMutualAuth enables mutual TLS by setting the CA file for client
// certificate verification. Also sets TLSEnabled=true so that missing
// cert/key files fail explicitly in Validate() rather than silently
// downgrading to plaintext.
func (b *ServerBuilder) WithTLSMutualAuth(caFile string) *ServerBuilder {
	b.config.Security.TLSEnabled = true
	b.config.Security.TLSCAFile = caFile
	return b
}

// WithMaxConnections sets the maximum number of concurrent connections
func (b *ServerBuilder) WithMaxConnections(max int) *ServerBuilder {
	b.config.Network.MaxConnections = max
	return b
}

// Build constructs the server with all configured components
func (b *ServerBuilder) Build() (*Server, error) {
	// Validate configuration
	if err := b.config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	// Create logger if not provided
	logger := b.logger
	if logger == nil {
		zapLogger, err := createZapLogger(b.config.Server.LogLevel, b.config.Server.LogFile)
		if err != nil {
			return nil, fmt.Errorf("failed to create logger: %w", err)
		}
		logger = &ZapLoggerAdapter{logger: zapLogger}
	}

	metricsCollector := b.metrics
	if metricsCollector == nil {
		metricsCollector = &NoOpMetricsCollector{}
	}

	var (
		unifiedBroker    UnifiedBroker
		clusterBroker    *ClusterBroker
		clusterMode      bool
		ownedClusterNode *cluster.Node
	)
	cleanupOwned := true
	defer func() {
		if cleanupOwned && ownedClusterNode != nil {
			_ = ownedClusterNode.Close()
		}
	}()

	if b.broker != nil {
		unifiedBroker = b.broker
		clusterBroker, clusterMode = unifiedBroker.(*ClusterBroker)
		if b.config.Cluster.Enabled() && !clusterMode {
			return nil, errors.New("cluster configuration requires a distributed broker")
		}
	} else {
		if b.config.Cluster.ID != "" && !b.config.Cluster.Local {
			return nil, errors.New("cluster configuration requires a distributed broker")
		}
		clusterraft.SetFullFlushSync(b.config.Durability() == interfaces.DurabilityFlush)
		shards := b.config.Cluster.Shards
		if shards == 0 {
			shards = 32
		}
		hotPayloads := clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)
		exchanges := NewExchangeProjection()
		node, err := cluster.OpenLocal(cluster.Config{
			Directory:                 filepath.Join(b.config.Storage.Path, "cluster"),
			Shards:                    shards,
			JournalQuotaBytes:         b.config.Cluster.JournalQuota(),
			ProcessDurability:         b.config.Durability() == interfaces.DurabilityProcess,
			RecoverStandaloneMessages: true,
			EnableAuthGroup:           b.config.MQTT.Enabled || b.config.Management.Enabled || b.config.Security.AuthenticationEnabled,
			ShardViews:                exchanges,
			HotPayloads:               hotPayloads,
			NewMachine: func(shard uint64) clusterraft.Machine {
				return exchanges.Attach(shard, NewClusterHotPayloadMachine(hotPayloads.ForShard(shard)))
			},
			ExpiryCommand: func(now time.Time) []byte {
				request, _ := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ExpireSessions, Deadline: now.UnixNano()})
				return request
			},
		})
		if err != nil {
			return nil, fmt.Errorf("failed to initialize local Raft cluster at %q: %w", b.config.Storage.Path, err)
		}
		ownedClusterNode = node
		deadline := time.Now().Add(15 * time.Second)
		var readyErr error
		for {
			readyErr = ownedClusterNode.Ready()
			if readyErr == nil {
				break
			}
			if !time.Now().Before(deadline) {
				return nil, fmt.Errorf("local Raft cluster at %q not ready within 15s: %w", b.config.Storage.Path, readyErr)
			}
			time.Sleep(10 * time.Millisecond)
		}
		clusterBroker = NewClusterBroker(ownedClusterNode)
		unifiedBroker = clusterBroker
		clusterMode = true
	}
	if clusterBroker != nil {
		clusterBroker.setMaxQueues(b.config.Server.MaxQueues)
		clusterBroker.setPermitTransientNonexclQueues(b.config.DeprecatedFeatures.Permit.TransientNonexclQueues)
	}

	// Create transaction manager
	transactionManager := transaction.NewTransactionManager()

	// Set the broker as the transaction executor
	executor := transaction.NewUnifiedBrokerExecutor(unifiedBroker)
	transactionManager.SetExecutor(executor)

	// Wire authentication: if WithAuthenticator was called, it implies auth is on.
	var authenticator interfaces.Authenticator
	if b.authenticator != nil {
		b.config.Security.AuthenticationEnabled = true
		authenticator = b.authenticator
	}

	// If auth is enabled but no authenticator was provided, construct from config.
	if authenticator == nil && b.config.Security.AuthenticationEnabled {
		var err error
		authenticator, err = b.constructAuthenticator()
		if err != nil {
			return nil, fmt.Errorf("failed to initialize authenticator: %w", err)
		}
		if authenticator == nil {
			return nil, fmt.Errorf("authentication enabled but authenticator construction yielded nil (fail-closed)")
		}
	}

	// Build mechanism registry from configured mechanisms (default PLAIN only).
	// Do NOT use auth.DefaultRegistry(); it does not include ANONYMOUS (opt-in only).
	var mechanismRegistry MechanismRegistry
	mechanisms := b.config.Security.AuthMechanisms
	if len(mechanisms) == 0 {
		mechanisms = []string{"PLAIN"}
	}
	registry := auth.RegistryForMechanisms(mechanisms)
	mechanismRegistry = NewMechanismRegistryAdapter(registry)

	// If auth is enabled, fail-closed if the authenticator is nil.
	if b.config.Security.AuthenticationEnabled {
		if authenticator == nil {
			return nil, fmt.Errorf("authentication enabled but no authenticator available (fail-closed)")
		}
	}

	alarm := buildAlarmThresholds(b.config)
	if clusterMode {
		if _, _, _, ok := clusterBroker.JournalAlarmBand(); ok {
			alarm = withJournalArm(alarm, clusterBroker.JournalAlarmBand)
		}
	}

	// Create the server. Server.Log is a raw *zap.Logger, so logger must be a
	// *ZapLoggerAdapter.
	server := &Server{
		Addr:               b.config.Network.Address,
		Connections:        make(map[string]*protocol.Connection),
		Log:                logger.(*ZapLoggerAdapter).logger,
		Config:             b.config,
		Broker:             unifiedBroker,
		TransactionManager: transactionManager,
		Authenticator:      authenticator,
		MechanismRegistry:  mechanismRegistry,
		MetricsCollector:   metricsCollector,
		StartTime:          time.Now(),
		// Retain the owned local cluster node so Shutdown closes exactly what
		// the builder created (and nothing injected by the caller).
		ownedClusterNode: ownedClusterNode,
		// Resolve resource-alarm thresholds + samplers. nil when alarms
		// are disabled, in which case the monitor is never spawned (zero-cost).
		alarm: alarm,
		// Management control plane: stored, never started here. The caller
		// starts it after Build; Shutdown stops it first.
		management: b.management,
	}

	// Bind the publisher-park diagnostics when the collector supports
	// them. The gauges are read at scrape time and are diagnostic only; the
	// bind is a no-op for any custom collector that does not implement the
	// binder.
	if binder, ok := metricsCollector.(PublisherParkStatsBinder); ok {
		binder.BindPublisherParkStats(server.PublisherParkStats)
	}

	// Bind the live gauges the collector reads AT SCRAPE
	// TIME. Each is a no-op for a collector that does not implement the
	// binder, and costs the hot path nothing (the counter is a plain atomic).
	if binder, ok := metricsCollector.(DepthGateStatsBinder); ok {
		binder.BindDepthGateStats(server.DepthGatedCurrent)
	}
	if binder, ok := metricsCollector.(ReaderPausedStatsBinder); ok {
		binder.BindReaderPausedStats(server.ReaderPausedCurrent)
	}
	if binder, ok := metricsCollector.(ReaderPendingStatsBinder); ok {
		binder.BindReaderPendingStats(server.ReaderPendingPeakBytes)
	}
	if binder, ok := metricsCollector.(SessionPursuitStatsBinder); ok {
		if cb, ok := unifiedBroker.(*ClusterBroker); ok {
			binder.BindSessionPursuitStats(cb.SessionsInPursuit)
		}
	}
	if binder, ok := metricsCollector.(RouteReadStatsBinder); ok {
		if cb, ok := unifiedBroker.(*ClusterBroker); ok {
			binder.BindRouteReadStats(cb.ExchangeRouteReads)
		}
	}
	if binder, ok := metricsCollector.(MessagesInflightStatsBinder); ok {
		if ic, ok := unifiedBroker.(interface{ InflightCount() int64 }); ok {
			binder.BindMessagesInflightStats(ic.InflightCount)
		}
	}

	server.Lifecycle = &LifecycleManager{}

	// With the publish-inflight lease enabled, the broker MUST
	// support non-blocking transient admission, otherwise a transient
	// publish parked in WaitForCapacity would hold leased bytes behind queue
	// backpressure, defeating the bound. (PublishInflightBudgetBytes = -1
	// disables the lease and this requirement.)
	if b.config.PublishInflightBudget() > 0 {
		if _, ok := unifiedBroker.(NonBlockingPublisher); !ok {
			return nil, fmt.Errorf("publish inflight budget is enabled but the configured broker lacks NonBlockingPublisher (PublishMessageAdmitted); set network.publishinflightbudgetbytes: -1 to disable the lease")
		}
	}

	// Build the publish-inflight lease limiter (it is otherwise
	// built lazily on the first publish, building it here wires the metrics
	// and the budget gauge at startup).
	_ = server.publishLimiter()

	if clusterMode {
		clusterBroker.cancelConsumers = server.notifyConsumersCancelled
		clusterBroker.log = server.Log
	} else {
		server.InitEntityCounters()
	}

	cleanupOwned = false
	return server, nil
}

// constructAuthenticator builds an authenticator from the security config.
// It is called when AuthenticationEnabled is true but no authenticator was
// explicitly provided via WithAuthenticator. Returns nil, nil if auth is
// disabled. Returns an error if the backend is unknown or the auth file
// does not exist (fail-closed, never auto-create a default guest file).
func (b *ServerBuilder) constructAuthenticator() (interfaces.Authenticator, error) {
	backend := b.config.Security.AuthenticationBackend
	if backend == "" {
		backend = "file"
	}

	switch backend {
	case "file":
		authPath := b.config.Security.AuthenticationFilePath
		if authPath == "" {
			if uf, ok := b.config.Security.AuthenticationConfig["user_file"]; ok {
				if s, ok := uf.(string); ok {
					authPath = s
				}
			}
		}
		if authPath == "" {
			return nil, fmt.Errorf("file authentication enabled but no auth file path configured")
		}
		if _, err := os.Stat(authPath); os.IsNotExist(err) {
			return nil, fmt.Errorf("auth file does not exist: %s", authPath)
		}
		authenticator, err := auth.NewFileAuthenticator(authPath)
		if err != nil {
			return nil, fmt.Errorf("failed to create file authenticator: %w", err)
		}
		return authenticator, nil
	default:
		return nil, fmt.Errorf("unsupported authentication backend: %s", backend)
	}
}

// ZapLoggerAdapter adapts zap.Logger to interfaces.Logger
type ZapLoggerAdapter struct {
	logger *zap.Logger
}

func (z *ZapLoggerAdapter) Debug(msg string, fields ...interfaces.LogField) {
	z.logger.Debug(msg, z.convertFields(fields)...)
}

func (z *ZapLoggerAdapter) Info(msg string, fields ...interfaces.LogField) {
	z.logger.Info(msg, z.convertFields(fields)...)
}

func (z *ZapLoggerAdapter) Warn(msg string, fields ...interfaces.LogField) {
	z.logger.Warn(msg, z.convertFields(fields)...)
}

func (z *ZapLoggerAdapter) Error(msg string, fields ...interfaces.LogField) {
	z.logger.Error(msg, z.convertFields(fields)...)
}

func (z *ZapLoggerAdapter) Fatal(msg string, fields ...interfaces.LogField) {
	z.logger.Fatal(msg, z.convertFields(fields)...)
}

func (z *ZapLoggerAdapter) With(fields ...interfaces.LogField) interfaces.Logger {
	return &ZapLoggerAdapter{logger: z.logger.With(z.convertFields(fields)...)}
}

func (z *ZapLoggerAdapter) Sync() error {
	return z.logger.Sync()
}

func (z *ZapLoggerAdapter) convertFields(fields []interfaces.LogField) []zap.Field {
	zapFields := make([]zap.Field, len(fields))
	for i, field := range fields {
		zapFields[i] = zap.Any(field.Key, field.Value)
	}
	return zapFields
}

// Helper functions

func parseZapLevel(level string) zap.AtomicLevel {
	switch level {
	case "debug":
		return zap.NewAtomicLevelAt(zapcore.DebugLevel)
	case "info":
		return zap.NewAtomicLevelAt(zapcore.InfoLevel)
	case "warn":
		return zap.NewAtomicLevelAt(zapcore.WarnLevel)
	case "error":
		return zap.NewAtomicLevelAt(zapcore.ErrorLevel)
	default:
		return zap.NewAtomicLevelAt(zapcore.InfoLevel)
	}
}

func createZapLogger(level, logFile string) (*zap.Logger, error) {
	// "silent" bypasses zap.Config entirely rather than mapping to a level
	// above Fatal: a real core still pays for encoding + a sink write on
	// every log-site guard check, and every "info"-level connection
	// lifecycle log plus the unconditional Error() on read-loop teardown
	// (server.go's readFrames) would otherwise land on stdout, go test
	// folds a test binary's stdout and stderr into one stream, so those
	// writes interleave mid-line with -bench output and corrupt it. Used by
	// benchmarks that spin up an embedded server (see versusURI in
	// versus_bench_test.go) where any log write is noise, not signal.
	if level == "silent" {
		return zap.NewNop(), nil
	}

	var zapConfig zap.Config

	if level == "debug" {
		zapConfig = zap.NewDevelopmentConfig()
	} else {
		zapConfig = zap.NewProductionConfig()
		zapConfig.Level = parseZapLevel(level)
	}

	if logFile != "" {
		zapConfig.OutputPaths = []string{logFile}
	}

	return zapConfig.Build()
}
