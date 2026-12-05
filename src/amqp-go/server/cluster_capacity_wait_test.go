package server

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestClusterPublishWaitsForShardCapacityInsteadOfNack(t *testing.T) {
	const (
		queue    = "capacity-wait"
		total    = 1000
		bodySize = 64 << 10
	)
	state := &localClusterMachine{capMessages: shardTestMessages}
	var refusals atomic.Int64
	b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
		reply, err := state.Submit(ctx, key, wire)
		if err == nil {
			if command, decodeErr := clusterqueue.DecodeCommand(wire); decodeErr == nil &&
				(command.Kind == clusterqueue.PublishBatch || command.Kind == clusterqueue.PublishMessage) {
				if decoded, decodeErr := clusterqueue.DecodeResponse(reply); decodeErr == nil && decoded.Err() != nil {
					refusals.Add(1)
				}
			}
		}
		return reply, err
	}))
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}
	conn, output := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)

	var acked, nacked atomic.Uint64
	go func() {
		for frame := range output {
			if frame.Type != protocol.FrameMethod || len(frame.Payload) < 4 {
				continue
			}
			switch uint16(frame.Payload[2])<<8 | uint16(frame.Payload[3]) {
			case protocol.BasicAck:
				ack := &protocol.BasicAckMethod{}
				if ack.Deserialize(frame.Payload[4:]) == nil {
					for {
						old := acked.Load()
						if ack.DeliveryTag <= old || acked.CompareAndSwap(old, ack.DeliveryTag) {
							break
						}
					}
				}
			case protocol.BasicNack:
				nacked.Add(1)
			}
		}
	}()

	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}
	published := make(chan error, 1)
	go func() {
		padding := strings.Repeat("x", bodySize-8)
		for i := range total {
			body := fmt.Sprintf("%08d", i) + padding
			if err := srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage("", queue, body), burst); err != nil {
				published <- err
				return
			}
			if i%10 == 9 {
				if err := burst.flush(); err != nil {
					published <- err
					return
				}
			}
		}
		published <- burst.flush()
	}()

	time.Sleep(2 * time.Second)
	require.Less(t, acked.Load(), uint64(total), "the shard must be full while nobody consumes")
	require.Positive(t, acked.Load())
	require.Zero(t, nacked.Load(), "capacity must hold the publisher instead of nacking")
	require.LessOrEqual(t, refusals.Load(), int64(16), "one probe per backoff step")
	select {
	case err := <-published:
		t.Fatalf("publisher finished while the shard was full: %v", err)
	default:
	}

	seen := make(map[string]int, total)
	for len(seen) < total {
		message, _, _, err := b.GetMessageForGetOwned(queue, true, "drain")
		require.NoError(t, err)
		if message == nil {
			select {
			case err := <-published:
				require.NoError(t, err)
				published <- nil
			default:
			}
			time.Sleep(time.Millisecond)
			continue
		}
		seen[string(message.Body[:8])]++
	}
	require.NoError(t, <-published)
	require.Eventually(t, func() bool { return acked.Load() == total }, 5*time.Second, 5*time.Millisecond)
	require.Zero(t, nacked.Load())
	for id, count := range seen {
		require.Equal(t, 1, count, "message %s consumed exactly once", id)
	}
	message, _, _, err := b.GetMessageForGetOwned(queue, true, "drain")
	require.NoError(t, err)
	require.Nil(t, message)
}

// fillShard publishes 64 KiB records straight to the shard until it answers
// ErrCapacity.
func fillShard(t *testing.T, b *ClusterBroker, queue string) {
	t.Helper()
	body := make([]byte, 64<<10)
	for range 2000 {
		ctx, cancel := clusterContext()
		result, err := b.submitPublishRecord(ctx, clusterTarget{Queue: queue}, b.publishRecord(nil, body), clusterqueue.PublishTag{})
		cancel()
		require.NoError(t, err)
		if result.Err() != nil {
			require.ErrorIs(t, result.Err(), clusterqueue.ErrCapacity)
			return
		}
	}
	t.Fatal("shard never reached capacity")
}

func isPublish(wire []byte) bool {
	command, err := clusterqueue.DecodeCommand(wire)
	return err == nil && (command.Kind == clusterqueue.PublishBatch || command.Kind == clusterqueue.PublishMessage)
}

func TestClusterCapacityBusyIsRetriedAndUncertainIsNot(t *testing.T) {
	state := &localClusterMachine{capMessages: shardTestMessages}
	var busy, uncertain atomic.Int64
	var committed atomic.Int64
	busy.Store(2)
	b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
		if isPublish(wire) {
			if busy.Add(-1) >= 0 {
				return nil, clusterraft.ErrBusy
			}
			if uncertain.Load() == 1 {
				return nil, cluster.ErrUncertain
			}
			committed.Add(1)
		}
		return state.Submit(ctx, key, wire)
	}))
	_, err := b.DeclareQueue("busy", true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.PublishMessage("", "busy", &protocol.Message{Body: []byte("one")}))
	require.EqualValues(t, 1, committed.Load(), "a busy rejection never entered the log and is resubmitted")

	uncertain.Store(1)
	before := committed.Load()
	err = b.PublishMessage("", "busy", &protocol.Message{Body: []byte("two")})
	require.ErrorIs(t, err, cluster.ErrUncertain)
	require.Equal(t, before, committed.Load())
}

func TestClusterCapacityWaitEndsWithConnectionOrDeadline(t *testing.T) {
	state := &localClusterMachine{capMessages: shardTestMessages}
	b := NewClusterBroker(state)
	_, err := b.DeclareQueue("full", true, false, false, nil)
	require.NoError(t, err)
	fillShard(t, b, "full")

	done := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- b.publishMessage("", "full", &protocol.Message{Body: make([]byte, 64<<10)}, nil, newCapacityWaiter(done), nil)
	}()
	select {
	case err := <-result:
		t.Fatalf("publish returned while the shard was full: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(done)
	select {
	case err := <-result:
		require.ErrorIs(t, err, errCapacityWaitAborted)
	case <-time.After(2 * time.Second):
		t.Fatal("closing the connection did not end the wait")
	}

	waiter := &capacityWaiter{deadline: time.Now().Add(50 * time.Millisecond)}
	_, err = b.publishRecordWaiting(waiter, clusterTarget{Queue: "full"}, b.publishRecord(nil, make([]byte, 64<<10)), 64<<10, nil)
	require.ErrorIs(t, err, broker.ErrMaxLengthExceeded)

	require.ErrorIs(t, newCapacityWaiter(nil).sleep(0), nil)
	require.WithinDuration(t, time.Now().Add(connectionlessWaitMax), newCapacityWaiter(nil).deadline, time.Second)
}

func TestClusterCapacityBurstClosedConnectionAbortsAndBusyResubmits(t *testing.T) {
	const queue = "burst-wait"
	state := &localClusterMachine{capMessages: shardTestMessages}
	var busy atomic.Int64
	busy.Store(1)
	var commits atomic.Int64
	b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
		if isPublish(wire) {
			if busy.Add(-1) >= 0 {
				return nil, clusterraft.ErrBusy
			}
			commits.Add(1)
		}
		return state.Submit(ctx, key, wire)
	}))
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}
	conn, _ := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)
	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}
	stage := func(prefix string, count int) {
		for i := range count {
			require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage("", queue, fmt.Sprintf("%s%d", prefix, i)+strings.Repeat("x", 64<<10)), burst))
		}
	}
	stage("a", 3)
	require.NoError(t, burst.flush())
	require.EqualValues(t, 1, commits.Load(), "the busy batch is resubmitted once, as one commit")
	require.EqualValues(t, 3, ch.ConfirmContig())

	fillShard(t, b, queue)
	stage("b", 3)
	go func() {
		time.Sleep(100 * time.Millisecond)
		close(conn.Done)
	}()
	finished := make(chan error, 1)
	go func() { finished <- burst.flush() }()
	select {
	case err := <-finished:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("closing the connection did not release the waiting burst")
	}
}

func TestClusterCapacityGateAdmitsOneProbePerStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var gate clusterCapacityGate
		probe, err := gate.admit(newCapacityWaiter(nil), "shard")
		require.NoError(t, err)
		require.False(t, probe, "an unmarked shard admits everyone without a claim")
		gate.refused("shard", false, false)
		for range 3 {
			gate.refused("shard", true, false)
		}
		var admitted, probes atomic.Int64
		waiting := make(chan struct{})
		defer close(waiting) // the seven left waiting abort
		for range 8 {
			go func() {
				if p, err := gate.admit(newCapacityWaiter(waiting), "shard"); err == nil {
					admitted.Add(1)
					if p {
						probes.Add(1)
					}
				}
			}()
		}
		time.Sleep(40 * time.Millisecond)
		synctest.Wait()
		require.Zero(t, admitted.Load(), "nobody proposes while the hint is live")
		time.Sleep(60 * time.Millisecond)
		synctest.Wait()
		require.EqualValues(t, 1, admitted.Load(), "one probe claims the expired hint")
		require.EqualValues(t, 1, probes.Load())
		gate.accepted("shard")
		require.Zero(t, gate.hinted.Load())
		_, err = gate.admit(newCapacityWaiter(nil), "shard")
		require.NoError(t, err)
		gate.refused("shard", false, false)
		require.EqualValues(t, 1, gate.hinted.Load())
		probe, err = gate.admit(newCapacityWaiter(nil), "shard")
		require.NoError(t, err)
		require.True(t, probe)
		gate.released("shard", false)
		require.True(t, gate.shards["shard"].capacityUntil.After(time.Now()), "a non-claimer does not wipe the claimer's hint")
		gate.released("shard", true)
		probe, err = gate.admit(newCapacityWaiter(nil), "shard")
		require.NoError(t, err)
		require.True(t, probe, "a released claim lets the next caller probe at once")
	})
}

func TestClusterCapacityConcurrentFirstRefusalsCountOnce(t *testing.T) {
	var gate clusterCapacityGate
	probes := make([]bool, 8)
	for i := range probes {
		var err error
		probes[i], err = gate.admit(newCapacityWaiter(nil), "shard")
		require.NoError(t, err)
		require.False(t, probes[i], "no hint yet, so nobody holds a claim")
	}
	var wg sync.WaitGroup
	for _, probe := range probes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			gate.refused("shard", probe, false)
		}()
	}
	wg.Wait()
	require.Equal(t, capacityBackoffMin, gate.shards["shard"].step, "eight simultaneous refusals are one step, not eight doublings")
	gate.refused("shard", true, false)
	require.Equal(t, 2*capacityBackoffMin, gate.shards["shard"].step)
}

func TestClusterCapacityConcurrentBurstsProposeAtMostTwicePerStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const queue = "stepped"
		state := &localClusterMachine{capMessages: shardTestMessages}
		var proposals atomic.Int64
		var counting atomic.Bool
		b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
			if counting.Load() && isPublish(wire) {
				proposals.Add(1)
			}
			return state.Submit(ctx, key, wire)
		}))
		_, err := b.DeclareQueue(queue, true, false, false, nil)
		require.NoError(t, err)
		fillShard(t, b, queue)
		counting.Store(true)

		done := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = b.publishMessage("", queue, &protocol.Message{Body: make([]byte, 64<<10)}, nil, newCapacityWaiter(done), nil)
			}()
		}
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		close(done)
		wg.Wait()
		// Steps of 10, 20, 40, 80, 160 and 320 ms fit in 500 ms. The first wave
		// may send up to eight proposals before the first refusal sets a hint.
		require.LessOrEqual(t, proposals.Load(), int64(8+2*6), "later steps send one probe each")
		b.capacity.mu.Lock()
		step := b.capacity.shards[queue].step
		b.capacity.mu.Unlock()
		require.GreaterOrEqual(t, step, capacityBackoffMin<<3, "the step doubles once per probe refusal")
		require.LessOrEqual(t, step, capacityBackoffMin<<6)
	})
}

func TestClusterPublishMessageAdmittedNeverWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewClusterBroker(&localClusterMachine{capMessages: shardTestMessages})
		_, err := b.DeclareQueue("full", true, false, false, nil)
		require.NoError(t, err)
		fillShard(t, b, "full")
		started := time.Now()
		_, err = b.PublishMessageAdmitted("", "full", &protocol.Message{Body: make([]byte, 64<<10)})
		require.ErrorIs(t, err, broker.ErrMaxLengthExceeded)
		require.Zero(t, time.Since(started), "the admitted publish never waits for room")
	})
}

func TestClusterPublishOversizeIsNackedNotParked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var proposed atomic.Int64
		state := &localClusterMachine{capMessages: shardTestMessages}
		b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
			if isPublish(wire) {
				proposed.Add(1)
			}
			return state.Submit(ctx, key, wire)
		}))
		_, err := b.DeclareQueue("big", true, false, false, nil)
		require.NoError(t, err)
		started := time.Now()
		err = b.publishMessage("", "big", &protocol.Message{Body: make([]byte, clusterqueue.MaxPublishEnvelopeBytes+1)}, nil, newCapacityWaiter(make(chan struct{})), nil)
		require.ErrorIs(t, err, broker.ErrMaxLengthExceeded)
		require.Zero(t, time.Since(started), "an oversize publish never waits for room")
		require.Zero(t, proposed.Load(), "an envelope no queue can admit is never proposed")
	})
}

func TestClusterPublishRecordEncodeCapacityMapsToMaxLength(t *testing.T) {
	b := NewClusterBroker(clusterSubmitFunc(func(context.Context, string, []byte) ([]byte, error) {
		return nil, clusterqueue.ErrCapacity
	}))
	_, err := b.publishRecordWaiting(newCapacityWaiter(nil), clusterTarget{Queue: "q"}, b.publishRecord(nil, []byte("x")), 1, nil)
	require.ErrorIs(t, err, broker.ErrMaxLengthExceeded)
}

func TestClusterPublishBurstToMissingQueueSettlesAllItems(t *testing.T) {
	b := NewClusterBroker(&localClusterMachine{capMessages: shardTestMessages})
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}
	conn, _ := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)
	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}
	for i := range 3 {
		require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage("", "missing", fmt.Sprint(i)), burst))
	}
	require.NoError(t, burst.flush())
	require.EqualValues(t, 3, ch.ConfirmContig())
}

type shardedSubmitter struct{ localClusterMachine }

func (*shardedSubmitter) WorkShard(string) uint64 { return 7 }

func TestClusterCapacityKeyIsTheShardWhenKnown(t *testing.T) {
	require.Equal(t, "7", NewClusterBroker(&shardedSubmitter{}).capacityKey("a"))
	require.Equal(t, "7", NewClusterBroker(&shardedSubmitter{}).capacityKey("b"))
	require.Equal(t, "a", NewClusterBroker(&localClusterMachine{capMessages: shardTestMessages}).capacityKey("a"))
}

// A busy refusal means the shard cannot take a proposal now, like a full one.
// It must feed the per-shard gate so a burst of publishers sends one probe per
// backoff step instead of hammering the leader.
func TestClusterCapacityBusyFeedsGateAndBoundsAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const queue = "busy-gate"
		state := &localClusterMachine{capMessages: shardTestMessages}
		var attempts, commits atomic.Int64
		var refuse atomic.Bool
		refuse.Store(true)
		b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
			if isPublish(wire) {
				attempts.Add(1)
				if refuse.Load() {
					return nil, clusterraft.ErrBusy
				}
				commits.Add(1)
			}
			return state.Submit(ctx, key, wire)
		}))
		_, err := b.DeclareQueue(queue, true, false, false, nil)
		require.NoError(t, err)

		done := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			result <- b.publishMessage("", queue, &protocol.Message{Body: []byte("x")}, nil, newCapacityWaiter(done), nil)
		}()
		time.Sleep(time.Second)
		synctest.Wait()
		require.LessOrEqual(t, attempts.Load(), int64(8), "busy paces the single publisher through the gate's steps")
		require.EqualValues(t, 1, b.capacity.hinted.Load(), "the busy refusal marked the shard")

		refuse.Store(false)
		select {
		case err := <-result:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("publish did not commit after busy stopped")
		}
		require.EqualValues(t, 1, commits.Load())
		require.Zero(t, b.capacity.hinted.Load(), "the accepted proposal clears the hint")
		close(done)
	})
}

func TestClusterBurstBusyFeedsGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const queue = "busy-burst"
		state := &localClusterMachine{capMessages: shardTestMessages}
		var attempts atomic.Int64
		var refuse atomic.Bool
		refuse.Store(true)
		b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
			if isPublish(wire) {
				attempts.Add(1)
				if refuse.Load() {
					return nil, clusterraft.ErrBusy
				}
			}
			return state.Submit(ctx, key, wire)
		}))
		_, err := b.DeclareQueue(queue, true, false, false, nil)
		require.NoError(t, err)
		srv := &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}
		conn, _ := newPipeConnWithFrames(t)
		ch := protocol.NewChannel(1, conn)
		conn.Channels.Store(ch.ID, ch)
		ch.ConfirmMode.Store(true)
		burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}
		for i := range 3 {
			require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage("", queue, fmt.Sprintf("m%d", i)+strings.Repeat("x", 64<<10)), burst))
		}
		finished := make(chan error, 1)
		go func() { finished <- burst.flush() }()
		time.Sleep(time.Second)
		synctest.Wait()
		require.LessOrEqual(t, attempts.Load(), int64(8))
		refuse.Store(false)
		select {
		case err := <-finished:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("burst did not commit after busy stopped")
		}
		require.EqualValues(t, 3, ch.ConfirmContig())
	})
}
