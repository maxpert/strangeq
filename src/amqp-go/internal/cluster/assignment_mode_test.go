//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package cluster

import (
	"os"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
)

func TestAssignmentsRequireFreshJournalAndMatchingPeerMode(t *testing.T) {
	legacy := journalTestNodeConfig(t)
	require.NoError(t, Initialize(legacy))
	before := journalTestStorageDigest(t, legacy.Directory)
	incompatible := legacy
	incompatible.ExperimentalAssignments = true
	_, err := Open(incompatible)
	require.ErrorContains(t, err, "storage mode")
	require.Equal(t, before, journalTestStorageDigest(t, legacy.Directory))

	fresh := journalTestNodeConfig(t)
	fresh.ExperimentalAssignments = true
	require.NoError(t, Initialize(fresh))
	without := fresh
	without.ExperimentalAssignments = false
	_, err = Open(without)
	require.ErrorContains(t, err, "storage mode")

	node, err := Open(fresh)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	require.True(t, node.SupportsAssignments())
	body, err := node.client.Membership(t.Context(), fresh.Listen, nil)
	require.NoError(t, err)
	require.NotEmpty(t, body)

	peer, err := clusterwire.NewClient(clusterwire.Config{
		Listen: fresh.Listen, ClusterID: fresh.ClusterID, Token: fresh.Token, AllowInsecure: true,
		ProtocolVersion: peerProtocolBase + ackAndClaimPeerProtocol,
	})
	require.NoError(t, err)
	t.Cleanup(peer.Close)
	_, err = peer.Membership(t.Context(), fresh.Listen, nil)
	require.ErrorContains(t, err, "HTTP status 401")
}

func TestSmallBodyCompressionFencesLegacyStorageAndPeers(t *testing.T) {
	enableSmallBodies := func(cfg Config) Config {
		cfg.ExperimentalJournalSmallBodyCompression = true
		return cfg
	}
	legacy := journalTestNodeConfig(t)
	legacy.ExperimentalAssignments = true
	legacy.ExperimentalJournalBodyCompression = true
	require.NoError(t, Initialize(legacy))
	before := journalTestStorageDigest(t, legacy.Directory)
	err := Initialize(enableSmallBodies(legacy))
	require.ErrorContains(t, err, "storage mode")
	require.Equal(t, before, journalTestStorageDigest(t, legacy.Directory))

	fresh := journalTestNodeConfig(t)
	fresh.ExperimentalAssignments = true
	fresh.ExperimentalJournalBodyCompression = true
	small := enableSmallBodies(fresh)
	require.NoError(t, Initialize(small))
	node, err := Open(small)
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close()) }()
	body, err := node.client.Membership(t.Context(), small.Listen, nil)
	require.NoError(t, err)
	require.NotEmpty(t, body)

	peer, err := clusterwire.NewClient(clusterwire.Config{
		Listen: small.Listen, ClusterID: small.ClusterID, Token: small.Token, AllowInsecure: true,
		ProtocolVersion: peerProtocolBase + compressedBodyPeerProtocol,
	})
	require.NoError(t, err)
	t.Cleanup(peer.Close)
	_, err = peer.Membership(t.Context(), small.Listen, nil)
	require.ErrorContains(t, err, "HTTP status 401")
	require.NoError(t, node.Close())
	before = journalTestStorageDigest(t, small.Directory)
	_, err = Open(fresh)
	require.ErrorContains(t, err, "storage mode")
	require.Equal(t, before, journalTestStorageDigest(t, small.Directory))

	require.NoError(t, os.Remove(node.path(clusterStorageModeFile)))
	before = journalTestStorageDigest(t, small.Directory)
	_, err = Open(small)
	require.ErrorContains(t, err, "lost its persistent storage mode")
	_, err = Open(fresh)
	require.ErrorContains(t, err, "storage mode")
	require.Equal(t, before, journalTestStorageDigest(t, small.Directory))
}
