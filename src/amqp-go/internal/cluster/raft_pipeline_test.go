package cluster

import (
	"context"
	"encoding/base64"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// The peer holds its answer to one batch. The lane must keep sending: the
// next batches go in flight behind it, up to the window and no further, and
// the peer steps all of them in send order although the held one is a 1 MiB
// append and the ones behind it are tiny.
func TestRaftLanePipelinesBatchesInSendOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	receiver := raftSendBatchPeer{
		ordinary: make(chan raftSendBatchRequest, 2*raftSendWindow), snapshots: make(chan raftSendBatchRequest, 1),
	}
	cfg := clusterwire.Config{
		Listen: "127.0.0.1:0", ClusterID: "raft-pipeline", AllowInsecure: true,
		Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
	}
	peer, err := clusterwire.NewServer(cfg, receiver)
	require.NoError(t, err)
	require.NoError(t, peer.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		require.NoError(t, peer.Close(ctx))
	})
	client, err := clusterwire.NewClient(cfg)
	require.NoError(t, err)
	nodeCtx, stopNode := context.WithCancel(ctx)
	const group, target = 1, 2
	node := &Node{client: client, ctx: nodeCtx, cancel: stopNode, lanes: make(map[uint64][raftDataLanes + 1]chan packet)}
	node.current.Store(&view{Nodes: []Peer{{1, "127.0.0.1:1"}, {target, peer.Addr().String()}}})
	t.Cleanup(func() { require.NoError(t, node.Close()) })

	// The lane opens its stream with one batch and waits for the answer.
	opening := raftSendTestAppend(1)
	require.NoError(t, node.send(group, opening))
	close(awaitRaftSendBatch(t, ctx, receiver.ordinary, group, opening).release)
	awaitRaftLaneCharge(t, node, 0)

	big := raftSendTestAppend(2)
	big.Entries[0].Data = make([]byte, 1<<20)
	require.NoError(t, node.send(group, big))
	held := awaitRaftSendBatch(t, ctx, receiver.ordinary, group, big)
	charged := int64(proto.Size(big))
	sent := []*pb.Message{}
	for i := 1; i < max(raftSendWindow, 2); i++ {
		next := raftSendTestAppend(uint64(2 + i))
		require.NoError(t, node.send(group, next))
		charged += int64(proto.Size(next))
		// RED on a stop-and-wait lane, and with raftSendWindow = 1: the batch
		// stays queued until the held answer returns.
		awaitRaftFlights(t, node, i+1)
		sent = append(sent, next)
	}
	// The window is full: a burst stays queued, and stays charged.
	burst := []*pb.Message{raftSendTestAppend(50), raftSendTestAppend(51)}
	for _, message := range burst {
		require.NoError(t, node.send(group, message))
		charged += int64(proto.Size(message))
	}
	require.Never(t, func() bool { return raftLaneQueued(node, target, group) != len(burst) }, 50*time.Millisecond, 5*time.Millisecond,
		"the lane put more than raftSendWindow batches in flight")
	require.Equal(t, charged, node.sendBytes.Load(), "a batch in flight gave its bytes back before its answer")
	require.Empty(t, receiver.ordinary, "a batch overtook the one the peer is still holding")

	// Each answer lets the peer step the next batch, in send order; the
	// burst left the queue together as one batch.
	for _, next := range sent {
		close(held.release)
		held = awaitRaftSendBatch(t, ctx, receiver.ordinary, group, next)
	}
	close(held.release)
	close(awaitRaftSendBatch(t, ctx, receiver.ordinary, group, burst...).release)
	awaitRaftLaneCharge(t, node, 0)
	awaitRaftFlights(t, node, 0)
}

func awaitRaftLaneCharge(t *testing.T, node *Node, charged int64) {
	t.Helper()
	require.Eventually(t, func() bool { return node.sendBytes.Load() == charged }, 5*time.Second, time.Millisecond,
		"the lane kept bytes charged after the answer")
}
