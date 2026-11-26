//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package cluster

import (
	"os"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
)

// Assignment frames are gated by the shard's applied machine version, not by
// the node's mode. Below version 6 every route refuses them before any
// proposal; once the shard applies the upgrade they are proposed and accepted.
func TestLegacyClusterRejectsAssignmentCommandsBeforeProposal(t *testing.T) {
	c := newQueueClusterAt(t, 3, 3, 0, 1, clusterqueue.MachineVersionPipelines)
	for i := range c.nodes {
		c.start(i)
	}
	const queue = "mode-fence"
	leader := c.leader()
	follower := c.nodes[(leader+1)%3]
	declared := submitCommand(t, c.nodes[leader], clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue})
	open := clusterqueue.QueueCommand{
		Kind: clusterqueue.OpenQueueSession, Queue: queue, Incarnation: declared.Queue.Incarnation,
		Owner: "registered-consumer", Session: 1, Consumer: true, AutoAssign: true, Prefetch: 2,
		Deadline: time.Now().Add(time.Hour).UnixNano(),
	}
	credit := clusterqueue.QueueCommand{
		Kind: clusterqueue.SetAssignmentCredit, Queue: queue, Incarnation: open.Incarnation,
		Owner: open.Owner, Session: 1, Sequence: 1, Prefetch: 1,
	}
	requireInvalid := func(body []byte) {
		t.Helper()
		reply, err := clusterqueue.DecodeResponse(body)
		require.NoError(t, err)
		require.ErrorIs(t, reply.Err(), clusterqueue.ErrInvalidCommand)
		require.NotErrorIs(t, reply.Err(), ErrUncertain)
	}
	status := func() clusterraft.Status { return c.nodes[leader].group(1).Status() }
	before := status()
	for _, command := range []clusterqueue.QueueCommand{open, credit} {
		wire, err := clusterqueue.EncodeCommand(command)
		require.NoError(t, err)
		for name, n := range map[string]*Node{"leader": c.nodes[leader], "follower": follower} {
			// A gateway reads this refusal from the reply, so it must neither come
			// back as a retryable Submit error nor take a retry deadline.
			start := time.Now()
			body, err := n.Submit(t.Context(), queue, wire)
			require.NoError(t, err, name)
			require.Less(t, time.Since(start), time.Second, name)
			requireInvalid(body)
			wait, err := n.SubmitOrdered(t.Context(), queue, wire)
			require.NoError(t, err, name)
			body, err = wait(t.Context())
			require.NoError(t, err, name)
			requireInvalid(body)
		}
	}
	after := status()
	require.Equal(t, before.Applied, after.Applied)
	require.Equal(t, before.Commit, after.Commit)

	upgrade, err := clusterqueue.EncodeUpgradeMachine(clusterqueue.MachineVersionPushAssignments)
	require.NoError(t, err)
	submitData(t, follower, queue, upgrade)
	require.Eventually(t, func() bool {
		// Node.MachineVersion caches the first value at or above 5, so read
		// each replica's machine.
		for _, n := range c.nodes {
			var version uint8
			require.NoError(t, n.group(1).ObserveMachine(func(m clusterraft.Machine) { version = m.(versionedMachine).MachineVersion() }))
			if version < clusterqueue.MachineVersionPushAssignments {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "every replica applies the upgrade")
	submitCommand(t, follower, open)
	require.Greater(t, status().Applied, after.Applied, "at version 6 the session open is proposed and applied")
	submitCommand(t, c.nodes[leader], credit)
}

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
		ProtocolVersion: deadLetterPeerProtocolOffset + indexedStatePeerProtocolOffset + refMovePeerProtocolOffset + crossShardLendPeerProtocolOffset + publishDedupPeerProtocolOffset + pipelinesPeerProtocolOffset + orderedSubmitPeerProtocolOffset + pushAssignmentsPeerProtocolOffset + ackAndClaimPeerProtocol,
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
		ProtocolVersion: deadLetterPeerProtocolOffset + indexedStatePeerProtocolOffset + refMovePeerProtocolOffset + crossShardLendPeerProtocolOffset + publishDedupPeerProtocolOffset + pipelinesPeerProtocolOffset + orderedSubmitPeerProtocolOffset + pushAssignmentsPeerProtocolOffset + compressedBodyPeerProtocol,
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
