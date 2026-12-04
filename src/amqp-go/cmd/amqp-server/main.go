package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusteradmin"
	"github.com/maxpert/amqp-go/internal/clusterauth"
	"github.com/maxpert/amqp-go/internal/gcfloor"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/metrics"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/maxpert/amqp-go/server/management"
	"github.com/maxpert/amqp-go/server/management/web"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

const (
	httpScheme  = "http://"
	httpsScheme = "https://"

	banner = `
    ___   __  ______  ____        ______      
   /   | /  |/  / __ \/ __ \      / ____/___   
  / /| |/ /|_/ / / / / /_/ /_____/ / __/ __ \  
 / ___ / /  / / /_/ / ____/_____/ /_/ / /_/ /  
/_/  |_/_/  /_/\___\_/          \____/\____/   
                                               
AMQP 0.9.1 Server - High Performance Message Broker
Version: %s
`
)

// Build identity. These are variables, not constants, so -X can stamp them:
//
//	go build -ldflags "-X main.version=0.1.0 -X main.commit=abc1234 -X main.date=..."
//
// An unstamped source build says 0.1.0-dev so it is never mistaken for a
// release. Releases stamp from the tag with the leading "v" stripped.
var (
	version = "0.1.0-dev"
	commit  = "unknown"
	date    = "unknown"
)

// Compile-time contract: the telemetry collector is the management surface's
// metrics sink. If this stops compiling, the amqp_management_*
// families silently disappear from /metrics.
var _ management.ManagementMetricsSink = (*metrics.Collector)(nil)

// versionString is the one-line --version output.
func versionString() string {
	return fmt.Sprintf("amqp-server %s (commit %s, built %s, %s)", version, commit, date, runtime.Version())
}

// cliOptions holds the flags main() reads directly. Flags consumed by
// applyFlagOverrides are registered on the FlagSet and read back by name
// through flag.Visit, so they need no field here.
type cliOptions struct {
	configFile        *string
	showVersion       *bool
	generateConfig    *string
	healthcheck       *bool
	initializeCluster *bool
	demoSupervisor    *string
}

// newFlagSet defines the final CLI surface. Flag defaults are documentation
// only (0/""/false) because config supplies the real defaults; applyFlagOverrides
// uses flag.Visit so an unset flag never overwrites the config.
func newFlagSet() (*flag.FlagSet, *cliOptions) {
	fs := flag.NewFlagSet("amqp-server", flag.ExitOnError)
	o := &cliOptions{}

	o.configFile = fs.String("config", "", "Configuration file path (YAML/JSON)")
	o.showVersion = fs.Bool("version", false, "Show version and exit")
	o.generateConfig = fs.String("generate-config", "", "Generate default config file (mode 0600) and exit (e.g., config.yaml)")
	fs.Bool("enable-telemetry", false, "Enable telemetry HTTP endpoint (/metrics, /health)")
	fs.Int("telemetry-port", 0, "Telemetry HTTP server port (default from config: 9419)")
	fs.String("telemetry-address", "", "Telemetry bind address (default from config: 127.0.0.1)")
	fs.Bool("enable-pprof", false, "Enable pprof profiling endpoints (off by default; loopback only)")

	fs.Bool("management", false, "Enable the management (control-plane) HTTP API (default from config: management.enabled)")
	fs.String("management-address", "", "Management API bind address (default from config: 127.0.0.1)")
	fs.Int("management-port", 0, "Management API port (default from config: 15672)")
	o.initializeCluster = fs.Bool("initialize-cluster", false, "Initialize fresh data on an original cluster voter")
	o.demoSupervisor = fs.String("demo-supervisor-socket", "", "Private Unix socket for the local cluster demo supervisor")
	o.healthcheck = fs.Bool("healthcheck", false, "Probe the local /health endpoint and exit 0 (ready) or 1 (not ready)")

	fs.Bool("tls", false, "Enable TLS (amqps)")
	fs.String("tls-cert", "", "Path to TLS certificate file (PEM)")
	fs.String("tls-key", "", "Path to TLS private key file (PEM)")
	fs.String("tls-ca", "", "Path to TLS CA file for mutual TLS client verification (PEM)")

	return fs, o
}

// applyFlagOverrides applies only explicitly-set flags onto cfg.
func applyFlagOverrides(cfg *config.AMQPConfig, fs *flag.FlagSet) error {
	var firstErr error
	fs.Visit(func(f *flag.Flag) {
		value := f.Value.String()
		switch f.Name {
		case "tls":
			cfg.Security.TLSEnabled = value == "true"
		case "tls-cert":
			cfg.Security.TLSCertFile = value
		case "tls-key":
			cfg.Security.TLSKeyFile = value
		case "tls-ca":
			cfg.Security.TLSCAFile = value
		case "enable-telemetry":
			cfg.Telemetry.Enabled = value == "true"
		case "telemetry-port":
			port, err := strconv.Atoi(value)
			if err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("invalid --telemetry-port %q: %w", value, err)
				}
				return
			}
			cfg.Telemetry.Port = port
		case "telemetry-address":
			cfg.Telemetry.Address = value
		case "enable-pprof":
			cfg.Telemetry.PprofEnabled = value == "true"
		case "management":
			cfg.Management.Enabled = value == "true"
		case "management-address":
			cfg.Management.Address = value
		case "management-port":
			port, err := strconv.Atoi(value)
			if err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("invalid --management-port %q: %w", value, err)
				}
				return
			}
			cfg.Management.Port = port
		}
	})
	return firstErr
}

func printLoadReport(w io.Writer, report *config.LoadReport) {
	config.PrintLoadReport(w, report)
}

// mqttServerConfig maps the mqtt settings onto the gateway's configuration.
func mqttServerConfig(settings *interfaces.MQTTConfig, tlsConfig *tls.Config, auth mqtt.Authenticator) mqtt.Config {
	return mqtt.Config{
		Address:       settings.Address,
		TLSConfig:     tlsConfig,
		MaxPacketSize: settings.MaxPacketSize,
		Prefetch:      settings.Prefetch,
		Authenticator: auth,
	}
}

func main() {
	fs, opts := newFlagSet()
	_ = fs.Parse(os.Args[1:])

	if *opts.showVersion {
		fmt.Println(versionString())
		return
	}

	if *opts.generateConfig != "" {
		cfg := config.DefaultConfig()
		if err := cfg.Save(*opts.generateConfig); err != nil {
			log.Fatalf("Failed to generate config file: %v", err)
		}
		fmt.Printf("Generated default configuration: %s\n", *opts.generateConfig)
		fmt.Println("Edit the file and start server with: amqp-server --config " + *opts.generateConfig)
		return
	}

	if *opts.healthcheck {
		os.Exit(runHealthcheck(*opts.configFile))
	}

	if os.Getenv(daemonEnv) == "" {
		fmt.Printf(banner, version)
	}

	// Load: defaults -> file -> env, then explicitly-set flags. The --config
	// path is made absolute before loading so a later daemon chdir cannot
	// change which file was meant.
	configPath := *opts.configFile
	if configPath != "" {
		abs, err := filepath.Abs(configPath)
		if err != nil {
			log.Fatalf("Failed to resolve config file path %s: %v", configPath, err)
		}
		configPath = abs
	}

	cfg, report, err := config.LoadConfig(configPath)
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}
	if err := applyFlagOverrides(cfg, fs); err != nil {
		log.Fatalf("Invalid flags: %v", err)
	}

	cfg.Server.Version = version
	cwd, err := os.Getwd()
	if err != nil {
		log.Fatalf("Failed to determine working directory: %v", err)
	}
	cfg.ResolvePaths(cwd)
	if err := cfg.Validate(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}
	// Heap headroom for a small live heap; GOGC in the environment wins.
	defer gcfloor.Start(gcfloor.DefaultFloor)()

	var demoControl *clusteradmin.SupervisorClient
	if *opts.demoSupervisor != "" {
		if cfg.Cluster.ID == "" || cfg.Cluster.Local || !cfg.Cluster.AllowLoopbackPlaintext ||
			!cfg.Management.Enabled || cfg.Server.Daemonize || *opts.initializeCluster {
			log.Fatal("Demo supervision requires a foreground, addressed loopback broker with management enabled")
		}
		demoControl, err = clusteradmin.NewSupervisorClient(*opts.demoSupervisor, strconv.FormatUint(cfg.Cluster.NodeID, 10))
		if err != nil {
			log.Fatalf("Demo supervisor: %v", err)
		}
	}

	printLoadReport(os.Stderr, report)
	emitSecurityWarnings(os.Stderr, nil, cfg.SecurityWarnings())
	for _, mechanism := range cfg.UnknownMechanisms() {
		fmt.Fprintf(os.Stderr, "unknown auth mechanism %q ignored (supported: PLAIN, ANONYMOUS)\n", mechanism)
	}
	if cfg.Telemetry.PprofEnabled && !cfg.Telemetry.Enabled {
		fmt.Fprintln(os.Stderr, "warning: --enable-pprof has no effect without --enable-telemetry")
	}

	if *opts.initializeCluster {
		if _, err := openCluster(cfg, true); err != nil {
			log.Fatalf("Failed to initialize cluster voter: %v", err)
		}
		fmt.Println("Cluster voter storage initialized")
		return
	}

	// Daemon stages. Stage 0 waits for READY; stage 1 detaches and forks; the
	// final process resolves paths (above) before finalizeDaemon chdirs.
	switch os.Getenv(daemonEnv) {
	case "":
		if cfg.Server.Daemonize && !*opts.initializeCluster {
			if err := startDaemon(cfg.Server.LogFile); err != nil {
				log.Fatalf("Failed to daemonize: %v", err)
			}
			os.Exit(0)
		}
	case "1":
		if err := forkFinalDaemon(); err != nil {
			log.Fatalf("Failed to daemonize: %v", err)
		}
		os.Exit(0)
	case "2":
		if err := finalizeDaemon(cfg.Server.LogFile); err != nil {
			log.Fatalf("Failed to finalize daemon: %v", err)
		}
	}
	readyFile := daemonReadyFile()

	// Collector must exist before Build (the server binds it for hot-path
	// counters). The HTTP server is constructed only after Build returns, so
	// /health cannot report ready while recovery is still replaying the journal.
	var collector *metrics.Collector
	if cfg.Telemetry.Enabled || demoControl != nil {
		collector = metrics.NewCollector("amqp")
		collector.SetBuildInfo(version, commit, runtime.Version())
	}
	if cfg.Telemetry.Enabled {
		// Stage traces are read only through the telemetry server.
		stagetrace.SetSampleEvery(cfg.Telemetry.StageSample)
		metrics.RegisterStageTelemetry(prometheus.DefaultRegisterer)
	}

	clusterNode, err := openCluster(cfg, false)
	if err != nil {
		log.Fatalf("Failed to start cluster peer: %v", err)
	}
	if clusterNode != nil {
		lineage, nodeID := clusterNode.Identity()
		fmt.Printf("Cluster lineage: %s; node ID: %d\n", lineage, nodeID)
		if collector != nil {
			metrics.RegisterClusterTelemetry(prometheus.DefaultRegisterer, clusterNode.Telemetry)
		}
	}
	var raftAuth *auth.RaftAuthenticator
	if cfg.MQTT.Enabled || cfg.Management.Enabled || cfg.Security.AuthenticationEnabled {
		raftAuth = auth.NewRaftAuthenticator(clusterNode.AuthMachine(), clusterAuthSubmitter{node: clusterNode})
		authFile := cfg.Security.AuthenticationFilePath
		if authFile == "" {
			authFile, _ = cfg.Security.AuthenticationConfig["user_file"].(string)
		}
		if raftAuth.Epoch() == 0 && authFile != "" {
			if _, statErr := os.Stat(authFile); statErr == nil {
				importCtx, cancelImport := context.WithTimeout(context.Background(), 10*time.Second)
				imported, importErr := raftAuth.ImportFromFileAuth(importCtx, authFile)
				cancelImport()
				if importErr != nil {
					log.Printf("Warning: failed to import auth file %s into Raft auth store: %v", authFile, importErr)
				} else if imported > 0 {
					fmt.Printf("Imported %d user(s) from %s into Raft auth store\n", imported, authFile)
				}
			}
		}
	}
	serverBuilder := server.NewServerBuilder().WithConfig(cfg)
	var clusterBroker *server.ClusterBroker
	if clusterNode != nil {
		clusterBroker = server.NewClusterBroker(clusterNode)
		serverBuilder.WithUnifiedBroker(clusterBroker)
	}
	if raftAuth != nil && cfg.Security.AuthenticationEnabled {
		serverBuilder = serverBuilder.WithAuthenticator(raftAuth)
	}
	if collector != nil {
		serverBuilder = serverBuilder.WithMetrics(collector)
	}
	amqpServer, err := serverBuilder.Build()
	if err != nil {
		if clusterNode != nil {
			_ = clusterNode.Close()
		}
		log.Fatalf("Failed to create server: %v", err)
	}

	// Warnings again through the logger so they land in the journal/log file.
	for _, warning := range cfg.SecurityWarnings() {
		amqpServer.Log.Warn(warning, zap.String("component", "startup-security"))
	}
	for _, key := range report.UnknownKeys {
		amqpServer.Log.Warn(fmt.Sprintf("unknown config key %q ignored (check spelling; see config.sample.yaml)", key),
			zap.String("component", "startup-config"))
	}

	if cfg.Server.PidFile != "" {
		if err := writePIDFile(cfg.Server.PidFile); err != nil {
			log.Fatalf("Failed to write PID file: %v", err)
		}
	}

	var shuttingDown atomic.Bool
	var telemetryServer *metrics.Server
	var stopPoller context.CancelFunc
	var mgmtServer *management.Server
	if cfg.Telemetry.Enabled {
		telemetryServer = metrics.NewServerWithOptions(metrics.ServerOptions{
			Address:     cfg.Telemetry.Address,
			Port:        cfg.Telemetry.Port,
			EnablePprof: cfg.Telemetry.PprofEnabled,
			Ready: readyFunc(amqpServer.IsListening, func() error {
				if clusterNode != nil {
					if err := clusterNode.Ready(); err != nil {
						return err
					}
				}
				return serverHealth(amqpServer)()
			}, &shuttingDown),
			Annotate: func() string { return alarmAnnotation(amqpServer.AlarmState()) },
		})
		if err := telemetryServer.Listen(); err != nil {
			log.Fatalf("telemetry: %v", err)
		}
		go func() {
			if err := telemetryServer.Serve(); err != nil {
				log.Printf("telemetry server failed: %v", err)
			}
		}()

		base := httpScheme + telemetryServer.Addr().String()
		fmt.Printf("Telemetry server listening on %s\n", base)
		fmt.Printf("  Prometheus metrics: %s/metrics\n", base)
		fmt.Printf("  Health check: %s/health\n", base)
		if cfg.Telemetry.PprofEnabled {
			fmt.Printf("  Profiling index: %s/debug/pprof/\n", base)
			fmt.Printf("  CPU profile: curl -o cpu.prof '%s/debug/pprof/profile?seconds=30'\n", base)
		}
	}
	if collector != nil {
		pollerCtx, cancel := context.WithCancel(context.Background())
		stopPoller = cancel
		go collector.RunPoller(pollerCtx, metrics.PollerOptions{
			Queues: brokerQueueStats{b: amqpServer.Broker},
			Alarms: amqpServer.AlarmState,
			Log:    amqpServer.Log,
		})
	}

	errCh := make(chan error, 2)
	var mqttServer *mqtt.Server
	var mqttHTTPServer *mqtt.HTTPServer
	var mqttBridge *mqtt.Bridge
	var mqttStarter *mqttRecoveryStarter
	if cfg.MQTT.Enabled {
		var mqttTLS *tls.Config
		if cfg.MQTT.TLSEnabled {
			cert, tlsErr := tls.LoadX509KeyPair(cfg.MQTT.TLSCertFile, cfg.MQTT.TLSKeyFile)
			if tlsErr != nil {
				log.Fatalf("mqtt: load TLS key pair: %v", tlsErr)
			}
			mqttTLS = &tls.Config{
				MinVersion:   tls.VersionTLS12,
				Certificates: []tls.Certificate{cert},
			}
		}
		var mqttAuth mqtt.Authenticator
		if raftAuth != nil {
			mqttAuth = raftAuth
		}
		mqttConfig := mqttServerConfig(&cfg.MQTT, mqttTLS, mqttAuth)
		mqttServer, err = newMQTTGateway(&mqttConfig, clusterNode, clusterBroker)
		if err != nil {
			log.Fatalf("mqtt: initialize persistent gateway: %v", err)
		}
		if collector != nil {
			collector.BindMQTTLiveDropStats(mqttServer.LiveDropped)
		}
		if cfg.MQTT.WSEnabled {
			mqttHTTPServer = mqtt.NewHTTPServer(mqtt.HTTPConfig{
				Address:       cfg.MQTT.WSAddress,
				TLSConfig:     mqttTLS,
				Server:        mqttServer,
				Authenticator: mqttAuth,
			})
		}
		// newMQTTGateway installs the peer receiver for direct callers. The
		// production startup gate keeps it unavailable, along with TCP and
		// WS/HTTP, until the committed Will recovery fence succeeds.
		clusterNode.SetMQTTLiveReceiver(nil)
		ingressReady := make(chan struct{})
		mqttStarter = startMQTTAfterRecovery(mqttServer, mqttHTTPServer, mqttStartupHooks{
			prepareBridge: func() error {
				var err error
				mqttBridge, err = configureMQTTBridge(cfg.MQTT.BridgeEnabled, clusterBroker, mqttServer, ingressReady)
				if err != nil {
					return fmt.Errorf("mqtt bridge: %w", err)
				}
				return nil
			},
			activate: func() {
				clusterNode.SetMQTTLiveReceiver(mqttServer.ReceivePeerPublish)
				close(ingressReady)
			},
			onRetry: func(startErr error) {
				log.Printf("mqtt: data plane waiting for recovery/readiness: %v", startErr)
			},
			onFatal: func(startErr error) {
				errCh <- fmt.Errorf("mqtt data plane: %w", startErr)
			},
			onReady: func() {
				scheme := "mqtt://"
				if cfg.MQTT.TLSEnabled {
					scheme = "mqtts://"
				}
				fmt.Printf("MQTT server listening on %s%s\n", scheme, mqttServer.Addr().String())
				if mqttHTTPServer == nil {
					return
				}
				wsScheme := httpScheme
				if cfg.MQTT.TLSEnabled {
					wsScheme = httpsScheme
				}
				wsBase := wsScheme + mqttHTTPServer.Addr().String()
				fmt.Printf("MQTT WS/HTTP data plane listening on %s\n", wsBase)
				fmt.Printf("  WebSocket: %s/mqtt (alias: /ws)\n", wsBase)
				fmt.Printf("  Publish:   %s/publish\n", wsBase)
				fmt.Printf("  Retained:  %s/retained\n", wsBase)
				fmt.Printf("  Subscribe: %s/subscribe\n", wsBase)
			},
		})
	}

	// Management (control-plane) HTTP surface: a separate listener from
	// telemetry. It is off by default, loopback by default, and
	// strictly optional; a bind failure is fatal before the broker serves
	// (the surface is off-box-reachable, so silently skipping it would hide a
	// misconfiguration).
	if cfg.Management.Enabled {
		// Register the amqp_management_* families only when the surface is
		// enabled: with management disabled RegisterManagement is
		// never called and no family is registered. The compile-time assertion
		// above guarantees *metrics.Collector is the sink.
		var mgmtSink management.ManagementMetricsSink
		if collector != nil {
			collector.RegisterManagement()
			mgmtSink = collector
		}
		// The SPA renders its /metrics link from a CSP-safe <meta> the shell
		// carries, so the management surface must know the telemetry URL.
		// metricsURLFor omits the link for a wildcard bind and picks the
		// scheme from the control-plane TLS posture; see its doc comment.
		var metricsURL string
		if telemetryServer != nil {
			metricsURL = metricsURLFor(telemetryServer.Addr(), cfg.Management.TLS.Enabled)
		}
		var clusterObserver clusteradmin.Observer
		if clusterNode != nil {
			clusterObserver = clusterNode
		}
		mgmtAuth := amqpServer.Authenticator
		if raftAuth != nil {
			mgmtAuth = raftAuth
		}
		managementOptions := management.Options{
			Server:        amqpServer,
			Config:        cfg,
			Cluster:       clusterObserver,
			Authenticator: mgmtAuth,
			Logger:        amqpServer.Log,
			Metrics:       mgmtSink,
			Version:       version,
			Commit:        commit,
			BuildDate:     date,
			GoVersion:     runtime.Version(),
			UIHandler:     web.HandlerWithOptions(web.Options{MetricsURL: metricsURL}),
			MetricsScrape: metricsScrapeFunc(collector),
		}
		if mqttServer != nil {
			managementOptions.MQTT = mqttServer
		}
		if demoControl != nil {
			managementOptions.ClusterView = demoControl
			managementOptions.ClusterControl = demoControl
		}
		mgmtServer, err = management.New(managementOptions)
		if err != nil {
			log.Fatalf("management: %v", err)
		}
		if err := mgmtServer.Start(); err != nil {
			log.Fatalf("management: %v", err)
		}
		// Attach it so Server.Shutdown stops the control plane before storage
		// closes.
		amqpServer.SetManagement(mgmtServer)
		scheme := httpScheme
		if cfg.Management.TLS.Enabled {
			scheme = httpsScheme
		}
		base := scheme + mgmtServer.Addr().String()
		fmt.Printf("Management API listening on %s\n", base)
		fmt.Printf("  Version:  %s/api/strangeq/version\n", base)
		fmt.Printf("  Overview: %s/api/overview\n", base)
	}

	if clusterNode != nil && clusterNode.AuthMachine() != nil && (mqttServer != nil || mgmtServer != nil) {
		clusterNode.SetAuthOnChange(newAuthRevocationHook(clusterNode.AuthMachine(), mqttServer, mgmtServer))
	}

	// Signal handling must be installed before Start: SIGHUP's default action
	// terminates the process.
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	hupCh := make(chan os.Signal, 1)
	signal.Notify(hupCh, syscall.SIGHUP)
	go func() {
		for range hupCh {
			if err := reloadClusterPeers(clusterNode, cfg, configPath, cwd); err != nil {
				amqpServer.Log.Error("failed to activate peer transport", zap.Error(err))
			}
		}
	}()

	fmt.Printf("Starting AMQP server on %s\n", cfg.Network.Address)
	fmt.Printf("Storage path: %s (persistent)\n", cfg.Storage.Path)
	if cfg.Security.TLSEnabled {
		if cfg.Security.TLSCAFile != "" {
			fmt.Println("TLS: Enabled (mutual TLS, client cert required)")
		} else {
			fmt.Println("TLS: Enabled")
		}
	}
	if cfg.Security.AuthenticationEnabled {
		fmt.Println("Authentication: Enabled (Raft)")
	}
	fmt.Printf("Log level: %s\n", cfg.Server.LogLevel)

	stopRetentionLog := startJournalRetentionLog(amqpServer.Log, clusterNode, time.Second)

	go func() { errCh <- amqpServer.Start() }()

	for !amqpServer.IsListening() {
		select {
		case err := <-errCh:
			log.Fatalf("Server failed: %v", err)
		default:
			time.Sleep(50 * time.Millisecond)
		}
	}
	notifyDaemonReady(readyFile)
	if !isDaemonChild() {
		fmt.Println("Server ready - Press Ctrl+C to stop")
	}

	select {
	case err := <-errCh:
		if err != nil {
			log.Fatalf("Server failed: %v", err)
		}
		os.Exit(0)
	case <-sigCh:
	}

	// Flip readiness first so load balancers drain before the listener closes.
	shuttingDown.Store(true)
	fmt.Println("\nShutting down gracefully (30s budget)...")

	// A second signal means "stop waiting".
	go func() {
		<-sigCh
		fmt.Fprintln(os.Stderr, "second signal received: forcing exit")
		os.Exit(130)
	}()

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 30*time.Second)
	var shutdownErr error
	if mqttStarter != nil {
		mqttStarter.Stop()
	}
	if mqttBridge != nil {
		shutdownErr = errors.Join(shutdownErr, mqttBridge.Stop())
	}
	shutdownErr = errors.Join(shutdownErr, shutdownServer(amqpServer, shutdownCtx))
	if mqttHTTPServer != nil {
		shutdownErr = errors.Join(shutdownErr, mqttHTTPServer.Shutdown(shutdownCtx))
	}
	cancelShutdown()
	if mqttServer != nil {
		clusterNode.SetMQTTLiveReceiver(nil)
		shutdownErr = errors.Join(shutdownErr, mqttServer.Stop())
	}
	stopRetentionLog()
	if clusterNode != nil {
		if stats, ok := clusterNode.JournalWriteStats(); ok {
			log.Print(journalWriteStatsLine(stats))
		}
		log.Print(consumerDeliveryStatsLine(clusterBroker))
		shutdownErr = errors.Join(shutdownErr, clusterNode.Close())
	}

	if stopPoller != nil {
		stopPoller()
	}
	if telemetryServer != nil {
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
		_ = telemetryServer.Stop(stopCtx)
		cancelStop()
	}
	if cfg.Server.PidFile != "" {
		_ = os.Remove(cfg.Server.PidFile)
	}
	_ = amqpServer.Log.Sync()

	if shutdownErr != nil {
		log.Printf("Shutdown did not complete cleanly: %v", shutdownErr)
		os.Exit(1)
	}
	fmt.Println("Server stopped")
	os.Exit(0)
}

// clusterAuthSubmitter adapts *cluster.Node.SubmitAuth to auth.Submitter.
type clusterAuthSubmitter struct {
	node *cluster.Node
}

var _ auth.Submitter = clusterAuthSubmitter{}

func (s clusterAuthSubmitter) Submit(ctx context.Context, cmd []byte) ([]byte, error) {
	return s.node.SubmitAuth(ctx, cmd)
}

// newAuthRevocationHook returns a non-blocking clusterauth onChange callback
// that disconnects MQTT clients and invalidates management sessions when users
// are deleted or disabled.
func newAuthRevocationHook(machine *clusterauth.Machine, mqttServer *mqtt.Server, mgmtServer *management.Server) func(clusterauth.ChangeEvent) {
	return func(ev clusterauth.ChangeEvent) {
		var revoked []string
		switch ev.Kind {
		case clusterauth.ChangeDeleteUser:
			revoked = append(revoked, ev.Usernames...)
		case clusterauth.ChangeUpsertUser, clusterauth.ChangeBatchUpsert:
			if machine != nil {
				view := machine.View()
				for _, u := range ev.Usernames {
					if rec, ok := view.Users[u]; !ok || rec.Disabled {
						revoked = append(revoked, u)
					}
				}
			}
		}
		if len(ev.Usernames) == 0 {
			return
		}
		go func() {
			if mgmtServer != nil {
				mgmtServer.InvalidateUserSessions(ev.Usernames...)
			}
			if mqttServer != nil {
				for _, u := range revoked {
					mqttServer.KickUser(u)
				}
			}
		}()
	}
}

// runHealthcheck is the container probe mode. It reads the same config (and
// env) as the server, probes loopback when the bind is unspecified, and exits
// 0 only on HTTP 200.
func runHealthcheck(configPath string) int {
	if configPath != "" {
		if abs, err := filepath.Abs(configPath); err == nil {
			configPath = abs
		}
	}
	cfg, _, err := config.LoadConfig(configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck: failed to load configuration: %v\n", err)
		return 1
	}
	url := healthcheckURL(cfg.Telemetry.Address, cfg.Telemetry.Port)
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "healthcheck: %s returned %d\n", url, resp.StatusCode)
		return 1
	}
	return 0
}

func writePIDFile(pidFile string) error {
	pid := os.Getpid()
	return os.WriteFile(pidFile, []byte(fmt.Sprintf("%d\n", pid)), 0644)
}
