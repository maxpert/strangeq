package cluster

import (
	"context"
	"encoding/base64"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

type raftReceiptMachine struct {
	testMachine
	block   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (m *raftReceiptMachine) Snapshot() ([]byte, error) {
	if m.block.Load() {
		close(m.entered)
		<-m.release
	}
	return m.testMachine.Snapshot()
}

type raftReceiptHandler struct {
	*Node
	request chan struct{}
}

func (h *raftReceiptHandler) RaftStream(ctx context.Context, sender, id uint64, messages []*pb.Message) error {
	h.request <- struct{}{}
	return h.Node.RaftStream(ctx, sender, id, messages)
}

func TestReplicationReceiptPrecedesExclusiveCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const shard = 1
	replies := make(chan *pb.Message, 4)
	machine := &raftReceiptMachine{entered: make(chan struct{}), release: make(chan struct{})}
	group, err := clusterraft.Open(clusterraft.Config{
		ID: 2, GroupID: shard, Dir: t.TempDir(), Peers: []uint64{1, 2},
		Machine: machine, TickInterval: -1,
		Send: func(msg *pb.Message) error { replies <- msg; return nil },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, group.Close()) })
	require.NoError(t, group.Step(ctx, raftReceiptAppend(1, 1)))
	awaitRaftReceiptAppendReply(t, ctx, replies, 2)
	require.Equal(t, uint64(2), group.Status().Applied)

	cfg := clusterwire.Config{
		Listen: "127.0.0.1:0", ClusterID: "raft-receipt-test", AllowInsecure: true,
		Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)), Timeout: 5 * time.Second,
	}
	peers := []Peer{{1, "127.0.0.1:30101"}, {2, "127.0.0.1:30102"}}
	catalog, err := newCatalog(cfg.ClusterID, shard, peers)
	require.NoError(t, err)
	client, err := clusterwire.NewClient(cfg)
	require.NoError(t, err)
	nodeCtx, stopNode := context.WithCancel(t.Context())
	node := &Node{
		cfg: Config{Peer: peers[1], Shards: shard}, catalog: catalog, client: client,
		ctx: nodeCtx, cancel: stopNode, groups: map[uint64]*clusterraft.Group{shard: group},
	}
	node.current.Store(&catalog.initial)
	require.True(t, node.enrolled(node.view()))
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	handler := &raftReceiptHandler{Node: node, request: make(chan struct{}, 1)}
	node.wire, err = clusterwire.NewServer(cfg, handler)
	require.NoError(t, err)
	require.NoError(t, node.wire.Start())
	address := node.wire.Addr().String()

	machine.block.Store(true)
	var releaseOnce sync.Once
	releaseCheckpoint := func() {
		releaseOnce.Do(func() {
			machine.block.Store(false)
			close(machine.release)
		})
	}
	defer releaseCheckpoint()
	checkpoint := make(chan error, 1)
	go func() { checkpoint <- group.Snapshot(ctx) }()
	select {
	case <-machine.entered:
		// The follower holds its Raft group lock before persisting the checkpoint.
	case <-ctx.Done():
		t.Fatal("the follower did not enter the exclusive checkpoint")
	}

	// The peer acknowledges the frame once the group's inbox took it.
	receipt := make(chan error, 1)
	go func() {
		stream, err := client.OpenRaftStream(ctx, address, 1, 2, 0, clusterwire.NextRaftStreamGeneration(0), new(clusterwire.RaftStreamCounters))
		if err != nil {
			receipt <- err
			return
		}
		defer stream.Close()
		batch := []*pb.Message{raftReceiptAppend(2, 2), raftReceiptAppend(3, 2)}
		if err = stream.Send(0, 0, shard, batch, time.Now().Add(5*time.Second)); err == nil {
			var ack clusterwire.RaftStreamAck
			if ack, err = stream.ReadAck(); err == nil && (ack.Nack || ack.Cursor != 1) {
				err = errors.New("the peer refused the frame")
			}
		}
		receipt <- err
	}()
	select {
	case <-handler.request:
	case <-ctx.Done():
		select {
		case err := <-receipt:
			t.Fatalf("peer frame was lost before reaching the Raft handler: %v", err)
		default:
			t.Fatal("peer frame did not reach the Raft handler")
		}
	}
	// A hang guard: the checkpoint stays held, so a receipt that waited for
	// it would never come.
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	select {
	case err := <-receipt:
		require.NoError(t, err)
	case reply := <-replies:
		t.Fatalf("follower replied before its group could persist the append: %v", reply)
	case <-deadline.C:
		t.Fatal("peer receipt waited for the exclusive Raft checkpoint")
	}
	select {
	case reply := <-replies:
		t.Fatalf("receipt was mistaken for durable Raft completion: %v", reply)
	default:
	}

	releaseCheckpoint()
	select {
	case err := <-checkpoint:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("the follower did not complete its unblocked checkpoint")
	}
	awaitRaftReceiptAppendReply(t, ctx, replies, 3)
	awaitRaftReceiptAppendReply(t, ctx, replies, 4)
	require.Equal(t, uint64(4), group.Status().Applied, "the entire accepted batch must survive its receipt in order")
	require.NoError(t, node.Close())
	require.Empty(t, node.receipts.groups, "Node.Close must join and remove the group inbox")
	require.Zero(t, node.receipts.count)
	require.Zero(t, node.receipts.bytes)
}

// Raft keeps 64 appends in flight to a follower (MaxInflightMsgs) and a
// stream frame often carries one message. A follower whose group is held for
// a moment must still take all of them and the heartbeat behind them: the
// inbox is bounded by messages and bytes, not by frames. A refusal there
// throws away every frame of the group on the wire and drops the follower to
// probe.
func TestRaftInboxHoldsRaftsWholeAppendWindowInSingleMessageFrames(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const shard = 1
	replies := make(chan *pb.Message, 4)
	machine := &raftReceiptMachine{entered: make(chan struct{}), release: make(chan struct{})}
	group, err := clusterraft.Open(clusterraft.Config{
		ID: 2, GroupID: shard, Dir: t.TempDir(), Peers: []uint64{1, 2},
		Machine: machine, TickInterval: -1,
		Send: func(msg *pb.Message) error {
			select {
			case replies <- msg:
			default:
			}
			return nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, group.Close()) })
	require.NoError(t, group.Step(ctx, raftReceiptAppend(1, 1)))
	awaitRaftReceiptAppendReply(t, ctx, replies, 2)
	peers := []Peer{{1, "127.0.0.1:30101"}, {2, "127.0.0.1:30102"}}
	catalog, err := newCatalog("raft-inbox-test", shard, peers)
	require.NoError(t, err)
	nodeCtx, stopNode := context.WithCancel(t.Context())
	node := &Node{
		cfg: Config{Peer: peers[1], Shards: shard}, catalog: catalog,
		ctx: nodeCtx, cancel: stopNode, groups: map[uint64]*clusterraft.Group{shard: group},
	}
	node.current.Store(&catalog.initial)
	t.Cleanup(func() { require.NoError(t, node.Close()) })

	machine.block.Store(true)
	// A failed assertion must still let the checkpoint go, or Close waits
	// for the group's lock forever.
	release := sync.OnceFunc(func() {
		machine.block.Store(false)
		close(machine.release)
	})
	defer release()
	checkpoint := make(chan error, 1)
	go func() { checkpoint <- group.Snapshot(ctx) }()
	select {
	case <-machine.entered:
		// The group's lock is held: the inbox runner cannot step.
	case <-ctx.Done():
		t.Fatal("the follower did not enter the exclusive checkpoint")
	}
	const frames = 64 + 8
	for frame := range frames {
		require.True(t, node.RaftStreamRoom(shard, 64<<10), "no room for single-message frame %d of %d", frame+1, frames)
		heartbeat := &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(2))}
		require.NoError(t, node.RaftStream(ctx, 1, shard, []*pb.Message{heartbeat}),
			"single-message frame %d of %d was refused", frame+1, frames)
	}
	release()
	require.NoError(t, <-checkpoint)
}

func raftReceiptAppend(previous, previousTerm uint64) *pb.Message {
	return &pb.Message{
		Type: pb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(2)),
		Index: new(previous), LogTerm: new(previousTerm), Commit: new(previous + 1),
		Entries: []*pb.Entry{{Type: pb.EntryNormal.Enum(), Index: new(previous + 1), Term: new(uint64(2))}},
	}
}

func awaitRaftReceiptAppendReply(t *testing.T, ctx context.Context, replies <-chan *pb.Message, index uint64) {
	t.Helper()
	select {
	case reply := <-replies:
		require.Equal(t, pb.MsgAppResp, reply.GetType())
		require.Equal(t, index, reply.GetIndex())
		require.False(t, reply.GetReject())
	case <-ctx.Done():
		t.Fatalf("the follower did not durably acknowledge append at index %d", index)
	}
}
