package server

import (
	"context"
	"hash/fnv"
	"sync/atomic"
	"testing"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/transaction"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// trackedClusterSubmitter wraps localClusterMachine with shard routing and
// counts PublishBatch vs PublishMessage commands for batching verification.
type trackedClusterSubmitter struct {
	localClusterMachine
	shardCount   uint64
	batchCount   atomic.Int64
	singleCount  atomic.Int64
	failOnSubmit atomic.Bool
}

func (c *trackedClusterSubmitter) WorkShard(queue string) uint64 {
	if c.shardCount <= 1 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(queue))
	return h.Sum64() % c.shardCount
}

func (c *trackedClusterSubmitter) Submit(ctx context.Context, key string, p []byte) ([]byte, error) {
	if c.failOnSubmit.Load() {
		return nil, assert.AnError
	}
	if cmd, err := clusterqueue.DecodeCommand(p); err == nil {
		switch cmd.Kind {
		case clusterqueue.PublishBatch:
			c.batchCount.Add(1)
		case clusterqueue.PublishMessage:
			c.singleCount.Add(1)
		}
	}
	return c.localClusterMachine.Submit(ctx, key, p)
}

func newClusterTxTestServer(t *testing.T, state ClusterSubmitter) *Server {
	t.Helper()
	cb := NewClusterBroker(state)
	srv, err := NewServerBuilder().
		WithConfig(config.DefaultConfig()).
		WithUnifiedBroker(cb).
		Build()
	require.NoError(t, err)
	return srv
}

func TestClusterTx_SelectIdempotentAndNonTxReturns406(t *testing.T) {
	state := &trackedClusterSubmitter{shardCount: 1}
	srv := newClusterTxTestServer(t, state)
	conn, frameCh := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(uint16(1), ch)

	// Non-transactional commit/rollback must return 406 PRECONDITION_FAILED.
	err := srv.handleTxCommit(conn, 1, []byte{})
	require.Error(t, err)
	var ce *ChannelError
	require.ErrorAs(t, err, &ce)
	assert.Equal(t, uint16(406), ce.Code)
	drainFrame(t, frameCh) // channel.close

	// Reset channel 2 for rollback test.
	ch2 := protocol.NewChannel(2, conn)
	conn.Channels.Store(uint16(2), ch2)
	err = srv.handleTxRollback(conn, 2, []byte{})
	require.Error(t, err)
	var ce2 *ChannelError
	require.ErrorAs(t, err, &ce2)
	assert.Equal(t, uint16(406), ce2.Code)
	drainFrame(t, frameCh) // channel.close

	// tx.select on channel 3 succeeds (no 540 NOT_IMPLEMENTED on ClusterBroker)
	// and calling tx.select again is idempotent, preserving buffered ops.
	ch3 := protocol.NewChannel(3, conn)
	conn.Channels.Store(uint16(3), ch3)
	require.NoError(t, srv.handleTxSelect(conn, 3, []byte{}))
	classID, methodID, _ := nextMethodFrame(t, frameCh)
	assert.Equal(t, uint16(90), classID)
	assert.Equal(t, uint16(11), methodID) // tx.select-ok

	_, err = srv.Broker.DeclareQueue("q-idem", true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, srv.processCompleteMessage(conn, 3, makePendingMessage("", "q-idem", "kept")))

	require.NoError(t, srv.handleTxSelect(conn, 3, []byte{}))
	classID, methodID, _ = nextMethodFrame(t, frameCh)
	assert.Equal(t, uint16(90), classID)
	assert.Equal(t, uint16(11), methodID)

	require.NoError(t, srv.handleTxCommit(conn, 3, []byte{}))
	drainFrame(t, frameCh) // tx.commit-ok

	msg, _, _, err := srv.Broker.GetMessageForGet("q-idem", true)
	require.NoError(t, err)
	require.NotNil(t, msg)
	assert.Equal(t, "kept", string(msg.Body))
}

func TestClusterTx_SingleShardBatchedAndMultiShardPerShard(t *testing.T) {
	t.Run("single-shard publishes batched together", func(t *testing.T) {
		state := &trackedClusterSubmitter{shardCount: 1}
		srv := newClusterTxTestServer(t, state)
		conn, frameCh := newPipeConnWithFrames(t)
		ch := protocol.NewChannel(1, conn)
		conn.Channels.Store(uint16(1), ch)

		_, err := srv.Broker.DeclareQueue("q-batch", true, false, false, nil)
		require.NoError(t, err)

		txSelect(t, srv, conn, frameCh, 1)
		for _, body := range []string{"m1", "m2", "m3", "m4"} {
			require.NoError(t, srv.processCompleteMessage(conn, 1, makePendingMessage("", "q-batch", body)))
		}
		assert.Zero(t, state.batchCount.Load())
		assert.Zero(t, state.singleCount.Load())

		txCommit(t, srv, conn, frameCh, 1)

		assert.Equal(t, int64(1), state.batchCount.Load(), "4 same-queue publishes must commit in a single PublishBatch")
		assert.Zero(t, state.singleCount.Load())

		for _, want := range []string{"m1", "m2", "m3", "m4"} {
			msg, _, _, gerr := srv.Broker.GetMessageForGet("q-batch", true)
			require.NoError(t, gerr)
			require.NotNil(t, msg)
			assert.Equal(t, want, string(msg.Body))
		}
	})

	t.Run("multi-shard publishes commit per-shard", func(t *testing.T) {
		state := &trackedClusterSubmitter{shardCount: 4}
		srv := newClusterTxTestServer(t, state)
		conn, frameCh := newPipeConnWithFrames(t)
		ch := protocol.NewChannel(1, conn)
		conn.Channels.Store(uint16(1), ch)

		// Find two queue names that hash to distinct shards.
		qA := "shard-queue-alpha"
		qB := ""
		for _, cand := range []string{"shard-queue-beta", "shard-queue-gamma", "shard-queue-delta", "shard-queue-epsilon"} {
			if state.WorkShard(cand) != state.WorkShard(qA) {
				qB = cand
				break
			}
		}
		require.NotEmpty(t, qB)

		_, err := srv.Broker.DeclareQueue(qA, true, false, false, nil)
		require.NoError(t, err)
		_, err = srv.Broker.DeclareQueue(qB, true, false, false, nil)
		require.NoError(t, err)

		txSelect(t, srv, conn, frameCh, 1)
		require.NoError(t, srv.processCompleteMessage(conn, 1, makePendingMessage("", qA, "a1")))
		require.NoError(t, srv.processCompleteMessage(conn, 1, makePendingMessage("", qA, "a2")))
		require.NoError(t, srv.processCompleteMessage(conn, 1, makePendingMessage("", qB, "b1")))
		require.NoError(t, srv.processCompleteMessage(conn, 1, makePendingMessage("", qB, "b2")))

		txCommit(t, srv, conn, frameCh, 1)
		assert.Equal(t, int64(2), state.batchCount.Load(), "each shard batches its own queue's publishes")

		for _, q := range []string{qA, qB} {
			for range 2 {
				msg, _, _, gerr := srv.Broker.GetMessageForGet(q, true)
				require.NoError(t, gerr)
				require.NotNil(t, msg)
			}
		}
	})
}

func TestClusterTx_AckAndRollbackRestoreWireTags(t *testing.T) {
	state := &trackedClusterSubmitter{shardCount: 1}
	srv := newClusterTxTestServer(t, state)
	conn, frameCh := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(uint16(1), ch)
	cb := srv.Broker.(*ClusterBroker)
	t.Cleanup(func() { cb.RequeueGetDeliveries(conn.ID) })

	_, err := cb.DeclareQueue("q-settle", true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, cb.PublishMessage("", "q-settle", &protocol.Message{Body: []byte("consume-me")}))

	// Deliver via get with manual ack so wire tag 1 is tracked on channel 1.
	_, msgID, _, err := cb.getMessageForChannel("q-settle", false, conn.ID, ch.ID)
	require.NoError(t, err)
	ch.TrackDelivery(1, msgID, "", true)

	txSelect(t, srv, conn, frameCh, 1)

	// Stage a publish and an ack, then rollback.
	require.NoError(t, srv.processCompleteMessage(conn, 1, makePendingMessage("", "q-settle", "rolled-back")))
	require.NoError(t, srv.handleBasicAck(conn, 1, makeAckPayload(1, false)))
	_, tracked := ch.ResolveWireTag(1)
	assert.False(t, tracked, "wire tag is taken while ack is buffered")

	txRollback(t, srv, conn, frameCh, 1)

	// Wire tag must be restored by undo closure, and publish must be discarded.
	_, tracked = ch.ResolveWireTag(1)
	assert.True(t, tracked, "rollback must restore wire tag via undo closure")
	info, err := cb.describe(context.Background(), "q-settle")
	require.NoError(t, err)
	assert.Zero(t, info.Ready, "rolled-back publish must not enter queue")
	assert.Equal(t, uint64(1), info.Unacknowledged, "rolled-back ack must leave message unacked")

	// Stage again and commit: publish commits, then ack commits.
	require.NoError(t, srv.processCompleteMessage(conn, 1, makePendingMessage("", "q-settle", "committed")))
	require.NoError(t, srv.handleBasicAck(conn, 1, makeAckPayload(1, false)))
	txCommit(t, srv, conn, frameCh, 1)

	info, err = cb.describe(context.Background(), "q-settle")
	require.NoError(t, err)
	assert.Equal(t, uint64(1), info.Ready)
	assert.Zero(t, info.Unacknowledged)
}

func TestClusterTx_StagingLimitEnforced(t *testing.T) {
	state := &trackedClusterSubmitter{shardCount: 1}
	cb := NewClusterBroker(state)
	tm := NewClusterTransactionManager(cb)
	tm.SetStagingLimits(16, 10)
	srv := &Server{
		Connections:        make(map[string]*protocol.Connection),
		Log:                zap.NewNop(),
		Broker:             cb,
		Config:             config.DefaultConfig(),
		MetricsCollector:   &NoOpMetricsCollector{},
		TransactionManager: tm,
	}

	conn, frameCh := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(uint16(1), ch)
	_, err := cb.DeclareQueue("q-cap", true, false, false, nil)
	require.NoError(t, err)

	txSelect(t, srv, conn, frameCh, 1)
	require.NoError(t, srv.processCompleteMessage(conn, 1, makePendingMessage("", "q-cap", "12345")))
	err = srv.processCompleteMessage(conn, 1, makePendingMessage("", "q-cap", "1234567890"))
	require.ErrorIs(t, err, transaction.ErrTxStagingLimitExceeded)
}
