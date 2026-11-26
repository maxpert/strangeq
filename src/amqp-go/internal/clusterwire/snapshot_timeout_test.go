package clusterwire

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

type slowChunkHandler struct {
	handlerFunc
	delay time.Duration
}

func (h slowChunkHandler) SnapshotChunk(ctx context.Context, _ SnapshotChunk) (uint64, error) {
	select {
	case <-time.After(h.delay):
		return 7, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestSnapshotChunkOutlivesPeerTimeout(t *testing.T) {
	t.Parallel()
	cfg := snapshotConfig()
	cfg.Timeout = time.Second
	client, address := startPeer(t, cfg, slowChunkHandler{delay: 2 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	next, err := client.SnapshotChunk(ctx, address, sampleChunk(64))
	require.NoError(t, err)
	require.Equal(t, uint64(7), next)
}

func TestSnapshotTokenRaftOutlivesPeerTimeout(t *testing.T) {
	t.Parallel()
	cfg := snapshotConfig()
	cfg.Timeout = time.Second
	handler := handlerFunc{raft: func(ctx context.Context, _ uint64, _ []*raftpb.Message) error {
		select {
		case <-time.After(2 * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	client, address := startPeer(t, cfg, handler)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	msg := &raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: new(uint64(1)), To: new(uint64(2)),
		Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: new(uint64(5)), Term: new(uint64(1)),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2}}}, Data: []byte("SQTOKEN1 x")}}
	require.NoError(t, client.Raft(ctx, address, 1, []*raftpb.Message{msg}))
}

func TestCommandStillTimesOutAtPeerTimeout(t *testing.T) {
	t.Parallel()
	cfg := snapshotConfig()
	cfg.Timeout = time.Second
	handler := handlerFunc{command: func(ctx context.Context, p []byte) ([]byte, error) {
		select {
		case <-time.After(3 * time.Second):
			return p, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	client, address := startPeer(t, cfg, handler)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	start := time.Now()
	_, err := client.Command(ctx, address, []byte("x"))
	require.Error(t, err)
	require.Less(t, time.Since(start), 2*time.Second)
}
