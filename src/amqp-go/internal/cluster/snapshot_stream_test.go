package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

type fakeSnapshot struct {
	data         []byte
	index, term  uint64
	abortAtRead  int // 1-based read number that fails; 0 never.
	reads        int
	closed       atomic.Bool
	readFailsErr error
}

func (f *fakeSnapshot) ReadAt(p []byte, off int64) (int, error) {
	f.reads++
	if f.abortAtRead != 0 && f.reads == f.abortAtRead {
		return 0, f.readFailsErr
	}
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (f *fakeSnapshot) Size() int64      { return int64(len(f.data)) }
func (f *fakeSnapshot) Index() uint64    { return f.index }
func (f *fakeSnapshot) Term() uint64     { return f.term }
func (f *fakeSnapshot) Checksum() uint32 { return 7 }
func (f *fakeSnapshot) Close() error     { f.closed.Store(true); return nil }

func tokenMessage(index, term uint64) *pb.Message {
	return &pb.Message{
		Type: pb.MsgSnap.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(term),
		Snapshot: &pb.Snapshot{
			Metadata: &pb.SnapshotMetadata{Index: new(index), Term: new(term), ConfState: &pb.ConfState{Voters: []uint64{1, 2}}},
			Data:     []byte("SQTOKEN1 test token"),
		},
	}
}

// streamPeer is a peer RPC server. chunk answers snapshot chunks and raft
// receives the final token message.
type streamPeer struct {
	routingPeer
	chunk func(clusterwire.SnapshotChunk) (uint64, error)
	raft  func([]*pb.Message) error
}

func (p streamPeer) SnapshotChunk(_ context.Context, c clusterwire.SnapshotChunk) (uint64, error) {
	return p.chunk(c)
}
func (p streamPeer) Raft(_ context.Context, _ uint64, m []*pb.Message) error { return p.raft(m) }

func startStreamPeer(t *testing.T, peer streamPeer) (clusterwire.Config, string) {
	t.Helper()
	cfg := clusterwire.Config{
		Listen: "127.0.0.1:0", ClusterID: "snapshot-stream", AllowInsecure: true, Timeout: 5 * time.Second,
		Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
	}
	server, err := clusterwire.NewServer(cfg, peer)
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, server.Close(ctx))
	})
	return cfg, server.Addr().String()
}

// reassembler is a receiver that stores chunks by offset like the real
// staging does: it only accepts the chunk at its next offset.
type reassembler struct {
	mu    sync.Mutex
	data  []byte
	calls int
	// hook may return (next, err, handled) to override the reply for one call.
	hook func(call int, c clusterwire.SnapshotChunk, r *reassembler) (uint64, error, bool)
}

func (r *reassembler) handle(c clusterwire.SnapshotChunk) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.hook != nil {
		if next, err, handled := r.hook(r.calls, c, r); handled {
			return next, err
		}
	}
	if c.Offset != uint64(len(r.data)) {
		if c.Offset == 0 {
			r.data = nil
		}
		return uint64(len(r.data)), nil
	}
	r.data = append(r.data, c.Data...)
	return uint64(len(r.data)), nil
}

func newStreamNode(t *testing.T, cfg clusterwire.Config, peerAddress string) *Node {
	t.Helper()
	client, err := clusterwire.NewClient(cfg)
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.Background())
	node := &Node{client: client, ctx: ctx, cancel: stop, lanes: make(map[uint64][raftDataLanes + 1]chan packet)}
	node.current.Store(&view{Nodes: []Peer{{1, "127.0.0.1:1"}, {2, peerAddress}}})
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	return node
}

type sendEvent struct {
	group, peer  uint64
	snapshot, ok bool
}

func recordSends(node *Node) (events func() []sendEvent) {
	var mu sync.Mutex
	var got []sendEvent
	node.observeSend = func(group, peer uint64, snapshot, ok bool) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, sendEvent{group, peer, snapshot, ok})
	}
	return func() []sendEvent {
		mu.Lock()
		defer mu.Unlock()
		return append([]sendEvent(nil), got...)
	}
}

func randomBytes(n int) []byte {
	out := make([]byte, n)
	var x uint32 = 12345
	for i := range out {
		x = x*1664525 + 1013904223
		out[i] = byte(x >> 24)
	}
	return out
}

func TestSnapshotStreamDoesNotChargeSendBudget(t *testing.T) {
	src := &fakeSnapshot{data: randomBytes(9 << 20), index: 10, term: 3}
	var node *Node
	var chunks, charged atomic.Int32
	recv := &reassembler{}
	final := make(chan []*pb.Message, 1)
	cfg, addr := startStreamPeer(t, streamPeer{
		chunk: func(c clusterwire.SnapshotChunk) (uint64, error) {
			chunks.Add(1)
			if node.sendBytes.Load() != 0 {
				charged.Add(1)
			}
			return recv.handle(c)
		},
		raft: func(m []*pb.Message) error { final <- m; return nil },
	})
	node = newStreamNode(t, cfg, addr)
	node.openTransfer = func(uint64, []byte) (snapshotSource, error) { return src, nil }
	events := recordSends(node)

	msg := tokenMessage(10, 3)
	require.NoError(t, node.send(5, msg))
	select {
	case got := <-final:
		require.Len(t, got, 1)
		require.Equal(t, msg.GetSnapshot().GetData(), got[0].GetSnapshot().GetData(), "the token itself is what Raft receives")
	case <-time.After(20 * time.Second):
		t.Fatal("the token message never arrived")
	}
	require.EqualValues(t, 3, chunks.Load(), "9 MiB streams as three 4 MiB chunks")
	require.Zero(t, charged.Load(), "the stream must not hold the peer replication budget")
	require.True(t, bytes.Equal(src.data, recv.data))
	require.Eventually(t, func() bool { return len(events()) == 1 }, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, []sendEvent{{5, 2, true, true}}, events())
	require.Zero(t, node.sendBytes.Load())
	require.True(t, src.closed.Load(), "the transfer is always closed")
}

func TestStreamFailureReportsSnapshotNotUnreachable(t *testing.T) {
	for _, tc := range []struct {
		name  string
		src   *fakeSnapshot
		chunk func(clusterwire.SnapshotChunk) (uint64, error)
		raft  func([]*pb.Message) error
	}{
		{"receiver rejects every chunk", &fakeSnapshot{data: randomBytes(1 << 20), index: 4, term: 2},
			func(clusterwire.SnapshotChunk) (uint64, error) { return 0, errors.New("receiver down") },
			func([]*pb.Message) error { return nil }},
		{"hold lost mid stream", &fakeSnapshot{data: randomBytes(9 << 20), index: 4, term: 2, abortAtRead: 2,
			readFailsErr: clusterraft.ErrSnapshotTransferAborted},
			func(c clusterwire.SnapshotChunk) (uint64, error) { return c.Offset + uint64(len(c.Data)), nil },
			func([]*pb.Message) error { return nil }},
		{"receiver cannot install the token", &fakeSnapshot{data: randomBytes(1 << 20), index: 4, term: 2},
			func(c clusterwire.SnapshotChunk) (uint64, error) { return c.Offset + uint64(len(c.Data)), nil },
			func([]*pb.Message) error { return clusterraft.ErrSnapshotPending }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, addr := startStreamPeer(t, streamPeer{chunk: tc.chunk, raft: tc.raft})
			node := newStreamNode(t, cfg, addr)
			node.openTransfer = func(uint64, []byte) (snapshotSource, error) { return tc.src, nil }
			events := recordSends(node)
			require.NoError(t, node.send(1, tokenMessage(4, 2)))
			require.Eventually(t, func() bool { return len(events()) >= 1 }, 30*time.Second, 10*time.Millisecond)
			// Close waits for the snapshot lane to exit, so every report the
			// send made has been seen.
			require.NoError(t, node.Close())
			require.Equal(t, []sendEvent{{1, 2, true, false}}, events(),
				"a failed stream is ReportSnapshot(false) exactly once, never ReportUnreachable")
			require.Zero(t, node.sendBytes.Load())
			require.True(t, tc.src.closed.Load())
		})
	}
}

func TestStreamResumeAfterChunkLoss(t *testing.T) {
	src := &fakeSnapshot{data: randomBytes(17 << 20), index: 9, term: 6}
	recv := &reassembler{}
	recv.hook = func(call int, c clusterwire.SnapshotChunk, r *reassembler) (uint64, error, bool) {
		switch call {
		case 2:
			// The chunk is stored but its reply is lost: the sender retries
			// the same offset and must follow the receiver's next.
			r.data = append(r.data, c.Data...)
			return 0, errors.New("reply lost"), true
		case 4:
			// The receiver loses the chunk it just acknowledged earlier and
			// asks for it again.
			r.data = r.data[:len(r.data)-len(c.Data)]
			return uint64(len(r.data)), nil, true
		}
		return 0, nil, false
	}
	var finals atomic.Int32
	cfg, addr := startStreamPeer(t, streamPeer{chunk: recv.handle, raft: func([]*pb.Message) error { finals.Add(1); return nil }})
	node := newStreamNode(t, cfg, addr)
	client := node.peerClient()
	msg := tokenMessage(9, 6)
	require.NoError(t, streamSnapshot(t.Context(), src, client, addr, 3, msg))
	require.True(t, bytes.Equal(src.data, recv.data), "the receiver reassembled the whole stream despite the loss")
	require.EqualValues(t, 1, finals.Load(), "the token is delivered once, after the last chunk")
	require.Greater(t, recv.calls, 5, "the loss forced extra chunk requests")
}

func TestStreamRestartsWhenReceiverAsksForZero(t *testing.T) {
	src := &fakeSnapshot{data: randomBytes(9 << 20), index: 9, term: 6}
	recv := &reassembler{}
	dropped := false
	recv.hook = func(call int, c clusterwire.SnapshotChunk, r *reassembler) (uint64, error, bool) {
		if c.Offset > 0 && !dropped {
			dropped = true
			r.data = nil // Staging expired.
			return 0, nil, true
		}
		return 0, nil, false
	}
	cfg, addr := startStreamPeer(t, streamPeer{chunk: recv.handle, raft: func([]*pb.Message) error { return nil }})
	node := newStreamNode(t, cfg, addr)
	require.NoError(t, streamSnapshot(t.Context(), src, node.peerClient(), addr, 3, tokenMessage(9, 6)))
	require.True(t, bytes.Equal(src.data, recv.data))
}

func TestStreamGivesUpAfterThreeRetries(t *testing.T) {
	src := &fakeSnapshot{data: randomBytes(1 << 20), index: 9, term: 6}
	var calls atomic.Int32
	cfg, addr := startStreamPeer(t, streamPeer{
		chunk: func(clusterwire.SnapshotChunk) (uint64, error) { calls.Add(1); return 0, errors.New("nope") },
		raft:  func([]*pb.Message) error { t.Error("token must not be sent after a failed stream"); return nil },
	})
	node := newStreamNode(t, cfg, addr)
	err := streamSnapshot(t.Context(), src, node.peerClient(), addr, 3, tokenMessage(9, 6))
	require.ErrorIs(t, err, errSnapshotStalled)
	require.EqualValues(t, 1+snapshotChunkRetries, calls.Load(), "the first attempt plus three retries")
}

func TestStreamAbortsOnTermChange(t *testing.T) {
	cfg, addr := startStreamPeer(t, streamPeer{
		chunk: func(clusterwire.SnapshotChunk) (uint64, error) { t.Error("no chunk may be sent"); return 0, nil },
		raft:  func([]*pb.Message) error { t.Error("no token may be sent"); return nil },
	})
	node := newStreamNode(t, cfg, addr)
	src := &fakeSnapshot{data: randomBytes(1 << 20), index: 9, term: 6}
	err := streamSnapshot(t.Context(), src, node.peerClient(), addr, 3, tokenMessage(9, 7))
	require.ErrorIs(t, err, errSnapshotTerm)
}

// replaceSnapshotBackoff swaps the chunk backoff for the test's duration.
func replaceSnapshotBackoff(t *testing.T, wait func(context.Context, time.Duration) bool) {
	saved := snapshotBackoff
	snapshotBackoff = wait
	t.Cleanup(func() { snapshotBackoff = saved })
}

func TestStreamBacksOffBetweenFailedChunks(t *testing.T) {
	src := &fakeSnapshot{data: randomBytes(1 << 20), index: 9, term: 6}
	recv := &reassembler{}
	var calls atomic.Int32
	cfg, addr := startStreamPeer(t, streamPeer{
		chunk: func(c clusterwire.SnapshotChunk) (uint64, error) {
			if calls.Add(1) <= 2 {
				return 0, errors.New("busy")
			}
			return recv.handle(c)
		},
		raft: func([]*pb.Message) error { return nil },
	})
	node := newStreamNode(t, cfg, addr)
	var backoffs []time.Duration
	replaceSnapshotBackoff(t, func(_ context.Context, d time.Duration) bool {
		backoffs = append(backoffs, d)
		return true
	})
	require.NoError(t, streamSnapshot(t.Context(), src, node.peerClient(), addr, 3, tokenMessage(9, 6)))
	require.Equal(t, []time.Duration{snapshotChunkBackoff, 2 * snapshotChunkBackoff}, backoffs,
		"each failed chunk waits a backoff that doubles")
	require.True(t, bytes.Equal(src.data, recv.data))
}

// A context that ends during a chunk's backoff ends the stream: the backoff
// would otherwise outlast the test.
func TestStreamBackoffEndsWithContext(t *testing.T) {
	src := &fakeSnapshot{data: randomBytes(1 << 20), index: 9, term: 6}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg, addr := startStreamPeer(t, streamPeer{
		chunk: func(clusterwire.SnapshotChunk) (uint64, error) { return 0, errors.New("busy") },
		raft:  func([]*pb.Message) error { return nil },
	})
	node := newStreamNode(t, cfg, addr)
	replaceSnapshotBackoff(t, func(ctx context.Context, _ time.Duration) bool {
		cancel()
		return sleepCtx(ctx, time.Duration(math.MaxInt64))
	})
	ended := make(chan error, 1)
	go func() { ended <- streamSnapshot(ctx, src, node.peerClient(), addr, 3, tokenMessage(9, 6)) }()
	select {
	case err := <-ended:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("the backoff outlived its context")
	}
}
