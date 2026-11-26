package cluster

import (
	"context"
	"encoding/base64"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

type raftLaneReceiver struct {
	routingPeer
	hold    uint64
	entered chan struct{}
	release chan struct{}
	arrived chan uint64

	mu   sync.Mutex
	seen map[uint64][]uint64
}

func (r *raftLaneReceiver) Raft(ctx context.Context, group uint64, messages []*pb.Message) error {
	r.mu.Lock()
	for _, m := range messages {
		r.seen[group] = append(r.seen[group], m.GetIndex())
	}
	r.mu.Unlock()
	if r.arrived != nil {
		r.arrived <- group
	}
	if group == r.hold {
		close(r.entered)
		select {
		case <-r.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func startRaftLaneNode(t *testing.T, receiver *raftLaneReceiver) *Node {
	t.Helper()
	cfg := clusterwire.Config{
		Listen: "127.0.0.1:0", ClusterID: "raft-lanes", AllowInsecure: true,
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
	ctx, stop := context.WithCancel(t.Context())
	node := &Node{client: client, ctx: ctx, cancel: stop, lanes: make(map[uint64][raftDataLanes + 1]chan packet)}
	node.current.Store(&view{Nodes: []Peer{{1, "127.0.0.1:1"}, {2, peer.Addr().String()}}})
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	return node
}

// A group whose 1 MiB MsgApp is stuck at the receiver must not delay another
// group's small message. Groups 2 and 4 share a lane when lanes are chosen by
// parity, and sit on different lanes with 8 lanes.
func TestRaftSlowReceiverDoesNotBlockOtherGroupLanes(t *testing.T) {
	const slow, fast = 2, 4
	receiver := &raftLaneReceiver{
		hold: slow, entered: make(chan struct{}), release: make(chan struct{}),
		arrived: make(chan uint64, 4), seen: map[uint64][]uint64{},
	}
	node := startRaftLaneNode(t, receiver)
	big := raftSendTestAppend(1)
	big.Entries[0].Data = make([]byte, 1<<20)
	require.NoError(t, node.send(slow, big))
	select {
	case <-receiver.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("slow group's MsgApp never reached the receiver")
	}
	require.Equal(t, uint64(slow), <-receiver.arrived)

	start := time.Now()
	require.NoError(t, node.send(fast, raftSendTestAppend(1)))
	select {
	case group := <-receiver.arrived:
		require.Equal(t, uint64(fast), group)
		require.Less(t, time.Since(start), 10*time.Millisecond, "fast group waited behind the slow group")
	case <-time.After(time.Second):
		close(receiver.release)
		t.Fatal("fast group blocked behind the slow group's lane")
	}
	close(receiver.release)
}

// 16 groups share 8 lanes. Each group's messages must reach the receiver in
// send order, whichever lane its neighbours use.
func TestRaftLanesKeepPerGroupFIFO(t *testing.T) {
	const groups, perGroup = 16, 200
	receiver := &raftLaneReceiver{hold: 1 << 40, seen: map[uint64][]uint64{}}
	node := startRaftLaneNode(t, receiver)
	var wg sync.WaitGroup
	for g := uint64(1); g <= groups; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := uint64(1); i <= perGroup; i++ {
				msg := raftSendTestAppend(i)
				msg.Index = new(i)
				for node.send(g, msg) != nil {
					time.Sleep(100 * time.Microsecond)
				}
			}
		}()
	}
	wg.Wait()
	require.Eventually(t, func() bool {
		receiver.mu.Lock()
		defer receiver.mu.Unlock()
		total := 0
		for _, seq := range receiver.seen {
			total += len(seq)
		}
		return total == groups*perGroup
	}, 15*time.Second, 5*time.Millisecond)
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	require.Len(t, receiver.seen, groups)
	for g, seq := range receiver.seen {
		for i, index := range seq {
			require.Equal(t, uint64(i+1), index, "group %d delivered out of order at position %d", g, i)
		}
	}
}

func TestRaftLaneIndexSeparatesSnapshotsAndKeepsGroupOnOneLane(t *testing.T) {
	receiver := &raftLaneReceiver{hold: 1 << 40, seen: map[uint64][]uint64{}}
	node := startRaftLaneNode(t, receiver)
	for g := uint64(0); g < 3*raftDataLanes; g++ {
		require.NoError(t, node.send(g, raftSendTestAppend(1)))
	}
	require.NoError(t, node.send(5, raftSendTestSnapshot(10)))
	node.sendMu.Lock()
	lanes := node.lanes[2]
	node.sendMu.Unlock()
	for i := range raftDataLanes {
		require.NotNil(t, lanes[i], "lane %d unused", i)
	}
	require.NotNil(t, lanes[raftDataLanes], "snapshot lane unused")
}
