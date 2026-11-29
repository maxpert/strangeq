package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

func TestUnifiedDefault_FreshNonExistentDirOpensLocalRaftAndReopens(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "fresh-data")

	// Boot 1: default config on a non-existent directory selects unified Raft.
	cfg1 := config.DefaultConfig()
	cfg1.Server.LogLevel = "silent"
	cfg1.Network.Address = "127.0.0.1:0"
	cfg1.Storage.Path = dataDir

	enabled, err := applyUnifiedEngineDefault(cfg1, false)
	require.NoError(t, err)
	require.True(t, enabled, "fresh data dir must default to unified Raft engine")
	require.True(t, cfg1.Cluster.Local)

	node1, err := openCluster(cfg1, false)
	require.NoError(t, err)
	require.NotNil(t, node1)
	require.Eventually(t, func() bool { return node1.Ready() == nil }, 15*time.Second, 20*time.Millisecond)
	lineage1, nodeID1 := node1.Identity()
	require.NotEmpty(t, lineage1)
	require.NotZero(t, nodeID1)

	_, err = os.Stat(filepath.Join(dataDir, "cluster"))
	require.NoError(t, err, "unified engine must create cluster/ directory")
	_, err = os.Stat(filepath.Join(dataDir, "wal"))
	require.True(t, os.IsNotExist(err), "unified engine must not create legacy wal/ directory")

	srv1, err := server.NewServerBuilder().
		WithConfig(cfg1).
		WithUnifiedBroker(server.NewClusterBroker(node1)).
		Build()
	require.NoError(t, err)
	errCh1 := make(chan error, 1)
	go func() { errCh1 <- srv1.Start() }()
	require.Eventually(t, srv1.IsListening, 5*time.Second, 10*time.Millisecond)

	conn1, err := amqp.Dial("amqp://guest:guest@" + srv1.Listener.Addr().String() + "/")
	require.NoError(t, err)
	ch1, err := conn1.Channel()
	require.NoError(t, err)
	require.NoError(t, ch1.Confirm(false))
	const queue = "unified-default-durable"
	_, err = ch1.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	confirm, err := ch1.PublishWithDeferredConfirmWithContext(ctx, "", queue, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		Body:         []byte("survives-default-restart"),
	})
	require.NoError(t, err)
	ok, err := confirm.WaitContext(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, ch1.Close())
	require.NoError(t, conn1.Close())

	shutCtx1, shutCancel1 := context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, srv1.Shutdown(shutCtx1))
	shutCancel1()
	require.NoError(t, node1.Close())

	// Boot 2: reopening the same directory with default config reopens the same
	// unified Raft identity and recovers the durable queue and message.
	cfg2 := config.DefaultConfig()
	cfg2.Server.LogLevel = "silent"
	cfg2.Network.Address = "127.0.0.1:0"
	cfg2.Storage.Path = dataDir

	enabled, err = applyUnifiedEngineDefault(cfg2, false)
	require.NoError(t, err)
	require.True(t, enabled, "existing unified-local dir must stay on unified Raft engine")
	require.True(t, cfg2.Cluster.Local)

	node2, err := openCluster(cfg2, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = node2.Close() })
	require.Eventually(t, func() bool { return node2.Ready() == nil }, 15*time.Second, 20*time.Millisecond)
	lineage2, nodeID2 := node2.Identity()
	require.Equal(t, lineage1, lineage2)
	require.Equal(t, nodeID1, nodeID2)

	srv2, err := server.NewServerBuilder().
		WithConfig(cfg2).
		WithUnifiedBroker(server.NewClusterBroker(node2)).
		Build()
	require.NoError(t, err)
	t.Cleanup(func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		_ = srv2.Shutdown(shutCtx)
	})
	errCh2 := make(chan error, 1)
	go func() { errCh2 <- srv2.Start() }()
	require.Eventually(t, srv2.IsListening, 5*time.Second, 10*time.Millisecond)

	conn2, err := amqp.Dial("amqp://guest:guest@" + srv2.Listener.Addr().String() + "/")
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn2.Close() })
	ch2, err := conn2.Channel()
	require.NoError(t, err)
	t.Cleanup(func() { _ = ch2.Close() })

	var delivered amqp.Delivery
	require.Eventually(t, func() bool {
		d, found, getErr := ch2.Get(queue, false)
		if getErr != nil || !found {
			return false
		}
		delivered = d
		return true
	}, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, []byte("survives-default-restart"), delivered.Body)
	require.NoError(t, delivered.Ack(false))
}

func TestUnifiedDefault_EmptyExistingDirSelectsUnifiedEngine(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Storage.Path = t.TempDir()

	enabled, err := applyUnifiedEngineDefault(cfg, false)
	require.NoError(t, err)
	require.True(t, enabled)
	require.True(t, cfg.Cluster.Local)

	node, err := openCluster(cfg, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	require.NoError(t, node.Close())
}

func TestUnifiedDefault_PreservesLegacyStandaloneDir(t *testing.T) {
	for _, legacySubdir := range []string{"wal", "metadata", "segments"} {
		t.Run(legacySubdir, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(dir, legacySubdir), 0o755))

			cfg := config.DefaultConfig()
			cfg.Storage.Path = dir

			enabled, err := applyUnifiedEngineDefault(cfg, false)
			require.NoError(t, err)
			require.False(t, enabled, "legacy dir containing %s/ must stay on legacy engine", legacySubdir)
			require.False(t, cfg.Cluster.Local)

			node, err := openCluster(cfg, false)
			require.NoError(t, err)
			require.Nil(t, node, "legacy standalone directory must not open a cluster node")

			// Explicitly forcing cluster.local on a legacy directory must still be rejected.
			cfg.Cluster.Local = true
			_, err = openCluster(cfg, false)
			require.ErrorContains(t, err, "local storage root contains unknown or legacy data")
		})
	}
}

func TestUnifiedDefault_RejectsMixedClusterAndLegacyDir(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "cluster"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "wal"), 0o755))

	cfg := config.DefaultConfig()
	cfg.Storage.Path = dir

	enabled, err := applyUnifiedEngineDefault(cfg, false)
	require.ErrorContains(t, err, "both cluster and legacy data")
	require.False(t, enabled)
	require.False(t, cfg.Cluster.Local)
}

func TestUnifiedDefault_RespectsInitializeClusterAndUnsafeRecovery(t *testing.T) {
	t.Run("initialize-cluster", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Storage.Path = filepath.Join(t.TempDir(), "fresh")

		enabled, err := applyUnifiedEngineDefault(cfg, true)
		require.NoError(t, err)
		require.False(t, enabled)
		require.False(t, cfg.Cluster.Local)

		_, err = openCluster(cfg, true)
		require.ErrorContains(t, err, "--initialize-cluster requires cluster configuration")
	})

	t.Run("unsafe-recovery", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Storage.Path = filepath.Join(t.TempDir(), "fresh")
		cfg.Storage.UnsafeRecovery = true

		enabled, err := applyUnifiedEngineDefault(cfg, false)
		require.NoError(t, err)
		require.False(t, enabled)
		require.False(t, cfg.Cluster.Local)
	})
}

func TestUnifiedDefault_RejectsOversizeMaxMessageSize(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Storage.Path = filepath.Join(t.TempDir(), "fresh")
	cfg.Server.MaxMessageSize = 1 << 30

	enabled, err := applyUnifiedEngineDefault(cfg, false)
	require.ErrorContains(t, err, "server.max_message_size")
	require.False(t, enabled)
	require.False(t, cfg.Cluster.Local)
}
