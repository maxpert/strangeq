package clusterwire

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

// heldPeer serves snapshot chunks and Raft batches that answer only when
// released, and commands that answer only once the caller has given up: a
// command only ends by its request's own timeout. (A command handler that
// returned at the server's own deadline, the same peer timeout, would race
// the client's with a 503.)
type heldPeer struct {
	handlerFunc
	entered   chan struct{}
	release   chan struct{}
	abandoned chan struct{}
}

func newHeldPeer() *heldPeer {
	p := &heldPeer{entered: make(chan struct{}, 1), release: make(chan struct{}), abandoned: make(chan struct{})}
	p.command = func(context.Context, []byte) ([]byte, error) {
		<-p.abandoned
		return nil, context.Canceled
	}
	p.raft = func(ctx context.Context, _ uint64, _ []*raftpb.Message) error {
		_, err := p.hold(ctx)
		return err
	}
	return p
}

func (p *heldPeer) hold(ctx context.Context) (uint64, error) {
	p.entered <- struct{}{}
	select {
	case <-p.release:
		return 7, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

//nolint:gocritic // the Handler interface takes the chunk by value.
func (p *heldPeer) SnapshotChunk(ctx context.Context, _ SnapshotChunk) (uint64, error) {
	return p.hold(ctx)
}

// commandTimesOut sends a command the peer never answers and requires it to
// end with a timeout. The peer timeout is the only thing that ends it.
func commandTimesOut(t *testing.T, peer *heldPeer, client *Client, address string) {
	t.Helper()
	// Registered after the server's cleanup, so the held handler ends before
	// Close waits for it.
	abandon := sync.OnceFunc(func() { close(peer.abandoned) })
	t.Cleanup(abandon)
	defer abandon()
	ended := make(chan error, 1)
	go func() {
		_, err := client.Command(context.Background(), address, []byte("x"))
		ended <- err
	}()
	select {
	case err := <-ended:
		var timeout net.Error
		require.True(t, errors.As(err, &timeout) && timeout.Timeout(), "the command ended without a timeout: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("a command outlived the peer timeout")
	}
}

// outlivesPeerTimeout starts a held snapshot request, lets a command on the
// same client time out at the peer timeout while the request is still held,
// then releases it: the request must still succeed.
func outlivesPeerTimeout(t *testing.T, peer *heldPeer, client *Client, address string, send func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- send(ctx) }()
	select {
	case <-peer.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the snapshot request never reached the peer")
	}
	commandTimesOut(t, peer, client, address)
	close(peer.release)
	select {
	case err := <-done:
		require.NoError(t, err, "the snapshot request was cut at the peer timeout")
	case <-time.After(10 * time.Second):
		t.Fatal("the released snapshot request never returned")
	}
}

func TestSnapshotChunkOutlivesPeerTimeout(t *testing.T) {
	t.Parallel()
	cfg := snapshotConfig()
	cfg.Timeout = time.Second
	peer := newHeldPeer()
	client, address := startPeer(t, cfg, peer)
	outlivesPeerTimeout(t, peer, client, address, func(ctx context.Context) error {
		next, err := client.SnapshotChunk(ctx, address, sampleChunk(64))
		if err == nil && next != 7 {
			return errors.New("the chunk's reply was lost")
		}
		return err
	})
}

func TestSnapshotTokenRaftOutlivesPeerTimeout(t *testing.T) {
	t.Parallel()
	cfg := snapshotConfig()
	cfg.Timeout = time.Second
	peer := newHeldPeer()
	client, address := startPeer(t, cfg, peer)
	msg := &raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: new(uint64(1)), To: new(uint64(2)),
		Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: new(uint64(5)), Term: new(uint64(1)),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2}}}, Data: []byte("SQTOKEN1 x")}}
	outlivesPeerTimeout(t, peer, client, address, func(ctx context.Context) error {
		return client.Raft(ctx, address, 1, []*raftpb.Message{msg})
	})
}

func TestCommandStillTimesOutAtPeerTimeout(t *testing.T) {
	t.Parallel()
	cfg := snapshotConfig()
	cfg.Timeout = time.Second
	peer := newHeldPeer()
	client, address := startPeer(t, cfg, peer)
	commandTimesOut(t, peer, client, address)
}
