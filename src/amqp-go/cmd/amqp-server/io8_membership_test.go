package main

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Proves the one-format membership path end to end: a joiner enrols with its nonce, survives its
// own restart and a seed restart, and a later joiner enrols too.
func TestIO8MembershipJoinRestartRejoin(t *testing.T) {
	const queue = "io8-membership"
	nodes := newTestCluster(t, 5, 3, 2)
	for i := range 3 {
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range 3 {
		nodes[i].start(t, false)
	}
	for i := range 3 {
		waitClusterBroker(t, &nodes[i])
	}
	writer := openClusterChannel(t, waitQueue(t, &nodes[0], queue, false))
	require.NoError(t, writer.Confirm(false))
	publishClusterConfirm(t, writer, queue, "before-join")

	memberCount := func(i int) int {
		status, err := nodes[i].node.Observe(context.Background())
		require.NoError(t, err)
		return len(status.Nodes)
	}
	requireMembers := func(running []int, want int) {
		t.Helper()
		for _, i := range running {
			require.Eventually(t, func() bool { return memberCount(i) == want }, 30*time.Second, 50*time.Millisecond,
				"node %d membership view must list %d nodes", i+1, want)
		}
	}
	requireFormat := func(i int) {
		t.Helper()
		dir := filepath.Join(nodes[i].config.Storage.Path, "cluster")
		identity, err := os.ReadFile(filepath.Join(dir, "journal-identity-v2.msgp"))
		require.NoError(t, err)
		require.Equal(t, i >= 3, regexp.MustCompile(`[0-9a-f]{32}`).Match(identity), "only joiners carry an enrolment nonce")
		for _, old := range []string{"journal-identity-v1.json", "catalog-cache", "peer-activation-v1.json"} {
			require.NoFileExists(t, filepath.Join(dir, old))
		}
	}
	serves := func(i int, body string) {
		t.Helper()
		ch := openClusterChannel(t, waitQueue(t, &nodes[i], queue, true))
		require.NoError(t, ch.Confirm(false))
		publishClusterConfirm(t, ch, queue, body)
		msg := getClusterMessage(t, ch, queue, body, false)
		require.NoError(t, msg.Ack(false))
		// basic.ack has no reply: wait for it to settle, or the restart that follows can beat it.
		waitClusterQueueDepth(t, &nodes[i], queue, 0, 0)
	}

	nodes[3].start(t, false)
	waitClusterBroker(t, &nodes[3])
	requireMembers([]int{0, 1, 2, 3}, 4)
	requireFormat(3)
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(nodes[3].config.Storage.Path, "cluster", "catalog-cache-v2"))
		return err == nil
	}, 15*time.Second, 50*time.Millisecond, "joiner must persist its catalog cache")
	reader := openClusterChannel(t, waitQueue(t, &nodes[3], queue, true))
	msg := getClusterMessage(t, reader, queue, "before-join", false)
	require.NoError(t, msg.Ack(false))
	waitClusterQueueDepth(t, &nodes[3], queue, 0, 0)
	serves(3, "after-join")

	nodes[3].close(t)
	nodes[3].start(t, false)
	waitClusterBroker(t, &nodes[3])
	requireMembers([]int{0, 1, 2, 3}, 4)
	requireFormat(3)
	serves(3, "after-joiner-restart")

	nodes[0].close(t)
	nodes[0].start(t, false)
	waitClusterBroker(t, &nodes[0])
	requireMembers([]int{0, 1, 2, 3}, 4)
	requireFormat(0)
	serves(0, "after-seed-restart")

	nodes[4].start(t, false)
	waitClusterBroker(t, &nodes[4])
	requireMembers([]int{0, 1, 2, 3, 4}, 5)
	requireFormat(4)
	serves(4, "after-fifth-join")

	waitClusterQueueDepth(t, &nodes[3], queue, 0, 0)
}
