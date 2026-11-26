package main

import (
	"sync"
	"testing"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

func TestOpenClusterSelectsFullFlushOnlyForFlushDurability(t *testing.T) {
	t.Cleanup(func() { clusterraft.SetFullFlushSync(false) })
	for _, tc := range []struct {
		mode string
		full bool
	}{
		{interfaces.DurabilityFlush, true},
		{interfaces.DurabilityBarrier, false},
		{"", false},
		{interfaces.DurabilityFlush, true},
		{interfaces.DurabilityProcess, false},
	} {
		cfg := config.DefaultConfig()
		cfg.Storage.Path = t.TempDir()
		cfg.Storage.Durability = tc.mode
		cfg.Cluster = config.ClusterConfig{Local: true, Shards: 1}
		node, err := openCluster(cfg, false)
		require.NoError(t, err, tc.mode)
		require.Equal(t, tc.full, clusterraft.FullFlushSync(), tc.mode)
		require.NoError(t, node.Close())
	}
}

// The level must already be set when the first journal sync of an open,
// recovery or initialize runs, on the local and the peer-cluster paths.
func TestOpenClusterSetsFlushBeforeFirstJournalSync(t *testing.T) {
	var mu sync.Mutex
	var seen []bool
	remove := clusterraft.SetJournalSyncProbe(func() {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, clusterraft.FullFlushSync())
	})
	t.Cleanup(remove)
	t.Cleanup(func() { clusterraft.SetFullFlushSync(false) })

	check := func(name string, open func() error) {
		t.Helper()
		clusterraft.SetFullFlushSync(false)
		mu.Lock()
		seen = nil
		mu.Unlock()
		require.NoError(t, open(), name)
		mu.Lock()
		defer mu.Unlock()
		require.NotEmpty(t, seen, name+": no journal sync ran")
		require.True(t, seen[0], name+": flush was not set at the first journal sync")
	}

	local := config.DefaultConfig()
	local.Storage.Path = t.TempDir()
	local.Storage.Durability = interfaces.DurabilityFlush
	local.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	check("local open", func() error {
		node, err := openCluster(local, false)
		if err == nil {
			err = node.Close()
		}
		return err
	})
	check("local reopen", func() error {
		node, err := openCluster(local, false)
		if err == nil {
			err = node.Close()
		}
		return err
	})

	peer := newTestCluster(t, 1, 1, 1)[0].config
	peer.Storage.Durability = interfaces.DurabilityFlush
	check("cluster initialize", func() error {
		_, err := openCluster(peer, true)
		return err
	})
	check("cluster open", func() error {
		node, err := openCluster(peer, false)
		if err == nil {
			err = node.Close()
		}
		return err
	})
}
