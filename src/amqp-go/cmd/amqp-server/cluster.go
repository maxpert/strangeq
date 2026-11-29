package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/server"
	"go.uber.org/zap"
)

// applyUnifiedEngineDefault selects the unified Raft journal engine
// (cluster.local: true) by default when amqp-server starts without explicit
// cluster configuration on a fresh data directory (non-existent or empty) or an
// existing unified-local data directory (containing only cluster/).
//
// Existing legacy standalone data directories (containing wal/, metadata/,
// segments/, etc. without cluster/) are preserved on the legacy engine so
// existing installations continue to boot without data loss. A directory that
// mixes cluster/ with legacy or unknown entries is rejected.
func applyUnifiedEngineDefault(cfg *config.AMQPConfig, initializeCluster bool) (bool, error) {
	if cfg.Cluster.Enabled() || initializeCluster || cfg.Storage.UnsafeRecovery {
		return false, nil
	}
	entries, err := os.ReadDir(cfg.Storage.Path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			cfg.Cluster.Local = true
			if err := cfg.Validate(); err != nil {
				cfg.Cluster.Local = false
				return false, err
			}
			return true, nil
		}
		return false, err
	}
	var hasCluster, hasOther bool
	for _, entry := range entries {
		if entry.Name() == "cluster" && entry.IsDir() {
			hasCluster = true
		} else {
			hasOther = true
		}
	}
	if hasCluster && hasOther {
		return false, errors.New("storage root contains both cluster and legacy data")
	}
	if hasOther {
		return false, nil
	}
	cfg.Cluster.Local = true
	if err := cfg.Validate(); err != nil {
		cfg.Cluster.Local = false
		return false, err
	}
	return true, nil
}

func openCluster(cfg *config.AMQPConfig, bootstrap bool) (*cluster.Node, error) {
	c := cfg.Cluster
	if !c.Enabled() {
		if _, err := os.Stat(filepath.Join(cfg.Storage.Path, "cluster")); err == nil {
			return nil, errors.New("persistent cluster storage requires its matching cluster configuration")
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if bootstrap {
			return nil, errors.New("--initialize-cluster requires cluster configuration")
		}
		return nil, nil
	}
	// The journal syncs while opening, recovering or initializing, so the level
	// must be set before any of them.
	clusterraft.SetFullFlushSync(cfg.Durability() == interfaces.DurabilityFlush)
	if c.Local && bootstrap {
		return nil, errors.New("local storage initializes when the broker opens")
	}
	if c.Local {
		entries, err := os.ReadDir(cfg.Storage.Path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		for _, entry := range entries {
			if entry.Name() != "cluster" || !entry.IsDir() {
				return nil, errors.New("local storage root contains unknown or legacy data")
			}
		}
	}
	options, err := clusterOptions(cfg)
	if err != nil {
		return nil, err
	}
	if c.Local {
		return cluster.OpenLocal(options)
	}
	if bootstrap {
		return nil, cluster.Initialize(options)
	}
	return cluster.Open(options)
}

func clusterOptions(cfg *config.AMQPConfig) (cluster.Config, error) {
	c := cfg.Cluster
	var token []byte
	var err error
	if c.PeerAddress != "" {
		token, err = os.ReadFile(c.TokenFile)
		if err != nil {
			return cluster.Config{}, fmt.Errorf("read cluster token: %w", err)
		}
	}
	listen := c.PeerListen
	if listen == "" {
		listen = c.PeerAddress
	}
	tlsConfig, err := loadPeerTLS(c)
	if err != nil {
		return cluster.Config{}, err
	}
	seeds := make([]cluster.Peer, 0, len(c.Seeds))
	for _, p := range c.Seeds {
		id, addr, err := config.ParseClusterSeed(p)
		if err != nil {
			return cluster.Config{}, err
		}
		seeds = append(seeds, cluster.Peer{ID: id, Address: addr})
	}
	// All data shards on the node share one bounded payload cache across both
	// local and multi-node cluster modes to avoid cold journal read pressure.
	hotPayloads := clusterqueue.NewShardedHotPayloadCache()
	options := cluster.Config{
		ClusterID: c.ID, Peer: cluster.Peer{ID: c.NodeID, Address: c.PeerAddress}, Seeds: seeds,
		Discovery: c.Discovery,
		Listen:    listen, Directory: filepath.Join(cfg.Storage.Path, "cluster"), Token: strings.TrimSpace(string(token)),
		Shards: c.Shards, AllowInsecure: c.AllowLoopbackPlaintext, TLS: tlsConfig,
		ProcessDurability:                       cfg.Durability() == interfaces.DurabilityProcess,
		JournalQuotaBytes:                       c.JournalQuota(),
		ExperimentalRaftRangeSync:               c.ExperimentalRaftRangeSync,
		ExperimentalAckAndClaim:                 c.ExperimentalAckAndClaim,
		ExperimentalAssignments:                 c.ExperimentalAssignments,
		ExperimentalReplicaBodies:               c.ExperimentalReplicaBodies,
		ExperimentalRaftJournalDualStream:       c.ExperimentalRaftJournalDualStream,
		ExperimentalJournalBodyCompression:      c.ExperimentalJournalBodyCompression,
		ExperimentalJournalSmallBodyCompression: c.ExperimentalJournalSmallBodyCompression,
		EnableAuthGroup:                         cfg.MQTT.Enabled || cfg.Management.Enabled || cfg.Security.AuthenticationEnabled,
		NewMachine: func(shard uint64) clusterraft.Machine {
			return server.NewClusterHotPayloadMachine(hotPayloads.ForShard(shard))
		},
		ExpiryCommand: func(now time.Time) []byte {
			request, _ := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ExpireSessions, Deadline: now.UnixNano()})
			return request
		},
	}
	return options, nil
}

func loadPeerTLS(c config.ClusterConfig) (*tls.Config, error) {
	if c.PeerCertFile == "" {
		return nil, nil
	}
	key, err := tls.LoadX509KeyPair(c.PeerCertFile, c.PeerKeyFile)
	if err != nil {
		return nil, fmt.Errorf("load peer TLS key pair: %w", err)
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{key}}
	if c.PeerCAFile != "" {
		pem, err := os.ReadFile(c.PeerCAFile)
		if err != nil {
			return nil, fmt.Errorf("read peer TLS CA: %w", err)
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("invalid peer TLS CA certificate")
		}
	}
	return cfg, nil
}

// reloadClusterPeers reads only peer settings; the running AMQP gateway and
// immutable local identity stay attached to the original node.
func reloadClusterPeers(node *cluster.Node, startup *config.AMQPConfig, configPath string, originalDirectory ...string) error {
	if node == nil || !startup.Cluster.Local {
		return nil
	}
	cfg, _, err := config.LoadConfig(configPath)
	if err != nil {
		return err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	if len(originalDirectory) > 0 {
		cwd = originalDirectory[0]
	}
	cfg.ResolvePaths(cwd)
	// Only peer settings are reloaded. Storage and protocol settings belong to
	// the running engine, so validate with the immutable startup settings.
	current := *startup
	current.Cluster.PeerAddress = cfg.Cluster.PeerAddress
	current.Cluster.PeerListen = cfg.Cluster.PeerListen
	current.Cluster.TokenFile = cfg.Cluster.TokenFile
	current.Cluster.PeerCertFile = cfg.Cluster.PeerCertFile
	current.Cluster.PeerKeyFile = cfg.Cluster.PeerKeyFile
	current.Cluster.PeerCAFile = cfg.Cluster.PeerCAFile
	current.Cluster.AllowLoopbackPlaintext = cfg.Cluster.AllowLoopbackPlaintext
	if err := current.Validate(); err != nil {
		return err
	}
	if current.Cluster.PeerAddress == "" {
		return nil
	}
	options, err := clusterOptions(&current)
	if err != nil {
		return err
	}
	return node.ActivatePeers(options)
}

// journalRetentionStatsLine is one debug line of the journal's retained bytes by
// holder. A run reads it per second to see whether retention tracks live data.
func journalRetentionStatsLine(stats clusterraft.JournalRetentionStats) string {
	return fmt.Sprintf("journal retention: used=%d limit=%d extents=%d sealed=%d leased=%d pinned_only=%d owner=%d root=%d uncovered=%d active=%d deferred_retiring=%d oldest_lease_lag=%d punch_passes=%d punched=%d punch_syncs=%d punch_failures=%d",
		stats.Used, stats.Limit, stats.Extents, stats.SealedBytes, stats.LeasedBytes, stats.PinnedOnlyBytes, stats.OwnerExtentBytes,
		stats.RootExtentBytes, stats.UncoveredBytes, stats.ActiveBytes, stats.DeferredRetiringBytes, stats.OldestLeaseLagBytes,
		stats.PunchPasses, stats.PunchedBytes, stats.PunchSyncs, stats.PunchFailures)
}

// startJournalRetentionLog logs the journal's retention stats at debug level
// every interval, and once more when the returned stop runs. With debug off or
// no cluster node it starts nothing and stop does nothing.
func startJournalRetentionLog(log *zap.Logger, node *cluster.Node, interval time.Duration) (stop func()) {
	if node == nil || log == nil || !log.Core().Enabled(zap.DebugLevel) {
		return func() {}
	}
	logOnce := func() {
		if stats, ok := node.RetentionStats(); ok {
			log.Debug(journalRetentionStatsLine(stats), zap.String("component", "journal-retention"))
		}
	}
	done, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				logOnce()
			case <-done:
				return
			}
		}
	}()
	return sync.OnceFunc(func() {
		close(done)
		<-finished
		logOnce()
	})
}

// journalWriteStatsLine is the one line logged at shutdown. A benchmark reads
// syncs, records and bytes per message from it.
func journalWriteStatsLine(stats clusterraft.JournalWriteStats) string {
	return fmt.Sprintf("journal write stats: frames=%d syncs=%d records=%d entries=%d bytes=%d busy_ns=%d idle_ns=%d busy_refusals=%d sync_ns=%d dir_syncs=%d dir_sync_ns=%d",
		stats.Frames, stats.Syncs, stats.Records, stats.Entries, stats.Bytes, stats.BusyNanos, stats.IdleWithQueueEmptyNanos, stats.BusyRefusals,
		stats.SyncNanos, stats.DirSyncs, stats.DirSyncNanos)
}

// consumerDeliveryStatsLine follows the journal line at shutdown: the claim
// commands consumer sessions issued, the assignment pages they took and the
// borrowed bodies they read from the local replica. A
// benchmark reads which delivery path ran from it. It ends with the holds set
// on a destination shard that refused lends for capacity and the wire bytes of
// the dead letters copied with their bodies, and the lend records refused for
// capacity that stayed pending to be retried.
func consumerDeliveryStatsLine(b *server.ClusterBroker) string {
	return fmt.Sprintf("consumer delivery stats: claim_commands=%d push_pages=%d borrow_local_hits=%d lend_capacity_holds=%d dead_letter_copy_bytes=%d lend_capacity_retries=%d",
		b.ConsumerClaimCommands(), b.PushPages(), b.BorrowLocalHits(), b.LendCapacityHolds(), b.DeadLetterCopyBytes(), b.LendCapacityRetries())
}
