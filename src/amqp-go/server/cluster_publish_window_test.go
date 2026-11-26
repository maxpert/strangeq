package server

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// These tests drive the real frame processor over a shard that holds commits,
// so what they see is what a connection does while its batches are in flight.

func TestPublishWindowKeepsBatchesInFlight(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	w.wf.holdCommits()
	w.start()

	const batches = 16
	var all []string
	for i := range batches {
		bodies := numbered("m", 2*i, 2*i+2)
		all = append(all, bodies...)
		w.sendBatch(i+1, bodies...)
	}
	require.Equal(t, batches, w.wf.inFlight(), "a connection keeps a whole window of batches in flight")
	require.Zero(t, w.describe(), "nothing is stored while the commit is held")

	// A 17th batch waits for room.
	extra := numbered("x", 0, 2)
	all = append(all, extra...)
	for _, body := range extra {
		w.send("", w.queue, body, false)
	}
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, batches, w.wf.inFlight(), "the window never holds more than its size")
	_, _, _, submits := w.wf.stats()
	require.Equal(t, batches, submits)

	w.wf.release()
	w.requireAcked(len(all))
	require.Equal(t, all, w.drain(), "every message is stored once, in publish order")
}

// Sixteen full batches from one connection ride one commit: the journal sees
// 1,024 entries behind a single sync.
func TestPublishWindowFillsOneSyncWithSixteenFullBatches(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	w.wf.holdCommits()
	w.start()

	var all []string
	for i := range 16 {
		bodies := numbered("m", 64*i, 64*i+64)
		all = append(all, bodies...)
		w.sendBatch(i+1, bodies...)
	}
	w.wf.release()
	w.requireAcked(len(all))

	frames, entries, maxPending, submits := w.wf.stats()
	require.Equal(t, 1, frames, "one commit covers the whole window")
	require.Equal(t, 1024, entries)
	require.Equal(t, 16, maxPending)
	require.Equal(t, 16, submits)
	require.Equal(t, all, w.drain())
}

// A batch refused for room while later batches are already in the log must not
// let them overtake it: they name it as their predecessor and are refused too.
func TestPublishWindowCapacityRefusalKeepsQueueOrder(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	full := fullShardReply(t)
	w.wf.reply = func(call int, _ []byte) ([]byte, bool) { return full, call == 1 }
	w.wf.holdCommits()
	w.start()

	var all []string
	for i := range 3 {
		bodies := numbered("m", 2*i, 2*i+2)
		all = append(all, bodies...)
		w.sendBatch(i+1, bodies...)
	}
	w.wf.release()
	w.requireAcked(len(all))
	require.Equal(t, all, w.drain(), "the refused batch is stored first, then the ones behind it")

	batches := w.log.of(clusterqueue.PublishBatch)
	// The first batch got a canned refusal and never reached the machine log.
	require.GreaterOrEqual(t, len(batches), 5)
	second, third := batches[0].PublisherTag(), batches[1].PublisherTag()
	require.EqualValues(t, 2, second.P, "the second batch names the first one's last sequence")
	require.Equal(t, second.Seq+1, third.P, "the third names the second's")
	for _, again := range batches[2:] {
		require.Zero(t, again.PublisherTag().P, "a batch sent again after settling has no predecessor")
	}
}

// A leader that dies with a window in flight leaves every batch uncertain. The
// fences settle them oldest first: nothing is stored twice and nothing is lost.
func TestPublishWindowCrashStoresEveryMessageOnce(t *testing.T) {
	for _, applied := range []int{0, 1, 2, 4} {
		t.Run(string(rune('0'+applied))+" applied", func(t *testing.T) {
			w := newWindowRig(t, 5, nil)
			w.wf.holdCommits()
			w.start()

			var all []string
			for i := range 4 {
				bodies := numbered("m", 3*i, 3*i+3)
				all = append(all, bodies...)
				w.sendBatch(i+1, bodies...)
			}
			w.wf.crash(applied, true)
			w.requireAcked(len(all))

			require.NoError(t, w.fake.replayLate(), "late copies reach the log after their callers gave up")
			require.EqualValues(t, len(all), w.describe(), "no duplicates and no losses")
			require.Equal(t, all, w.drain())
		})
	}
}

// basic.return for an unroutable message is on the wire before the confirm that
// covers it, with a later batch of the same channel still in flight.
func TestPublishWindowReturnPrecedesConfirm(t *testing.T) {
	w := newWindowRig(t, 5, withCatalog)
	require.NoError(t, w.b.DeclareExchange("x", "direct", true, false, false, nil))
	require.NoError(t, w.b.BindQueue(w.queue, "x", "k", nil))

	// The queue is gone by the time the first batch commits.
	var empty clusterqueue.Machine
	upgrade, err := clusterqueue.EncodeUpgradeMachine(5)
	require.NoError(t, err)
	_, err = empty.ApplyCommitted(upgrade, true)
	require.NoError(t, err)
	w.wf.reply = func(call int, data []byte) ([]byte, bool) {
		if call != 1 {
			return nil, false
		}
		reply, err := empty.ApplyCommitted(data, true)
		require.NoError(t, err)
		return reply, true
	}
	w.wf.holdCommits()
	w.start()

	w.send("x", "k", "r1", true)
	w.send("x", "k", "r2", true)
	require.Eventually(t, func() bool { return w.wf.inFlight() == 1 }, 5*time.Second, time.Millisecond)
	w.sendBatch(2, "s1", "s2")
	w.wf.release()

	returns, lastAck := 0, uint64(0)
	for lastAck < 4 {
		class, method, payload := nextMethodFrame(t, w.output)
		require.EqualValues(t, 60, class)
		switch method {
		case 50: // basic.return, then its content header and body
			ret := &protocol.BasicReturnMethod{}
			require.NoError(t, ret.Deserialize(payload))
			require.EqualValues(t, 312, ret.ReplyCode)
			require.EqualValues(t, protocol.FrameHeader, nextFrame(t, w.output).Type)
			body := nextFrame(t, w.output)
			require.EqualValues(t, protocol.FrameBody, body.Type)
			returns++
			require.Equal(t, []string{"r1", "r2"}[returns-1], string(body.Payload))
			require.Less(t, lastAck, uint64(returns), "a return comes before the confirm covering its tag")
		case protocol.BasicAck:
			ack := &protocol.BasicAckMethod{}
			require.NoError(t, ack.Deserialize(payload))
			require.GreaterOrEqual(t, uint64(returns), min(ack.DeliveryTag, 2), "a confirm follows the returns of the tags it covers")
			lastAck = ack.DeliveryTag
		default:
			t.Fatalf("unexpected method %d", method)
		}
	}
	require.Equal(t, 2, returns)
	require.Equal(t, []string{"s1", "s2"}, w.drain(), "the batch behind the returned one is stored")
}

// Closing the frame queue settles what is in flight before the processor ends.
func TestPublishWindowCloseDrainsInFlightBatches(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	w.wf.holdCommits()
	w.start()

	var all []string
	for i := range 3 {
		bodies := numbered("m", 2*i, 2*i+2)
		all = append(all, bodies...)
		w.sendBatch(i+1, bodies...)
	}
	w.closeFrames()
	select {
	case <-w.done:
		t.Fatal("the processor ended with batches in flight")
	case <-time.After(150 * time.Millisecond):
	}
	w.wf.release()
	select {
	case <-w.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the processor did not end after the window drained")
	}
	w.requireAcked(len(all))
	require.Equal(t, all, w.drain())
}

// A channel method sees every earlier publish stored and confirmed.
func TestPublishWindowChannelCloseWaitsForInFlightBatches(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	w.wf.holdCommits()
	w.start()
	w.sendBatch(1, "a", "b")
	w.sendBatch(2, "c", "d")
	w.push(protocol.EncodeMethodFrameForChannel(w.ch.ID, 20, protocol.ChannelClose, nil))
	w.requireNoFrames(150 * time.Millisecond)
	w.wf.release()

	w.requireAcked(4)
	class, method, _ := nextMethodFrame(t, w.output)
	require.EqualValues(t, 20, class)
	require.EqualValues(t, protocol.ChannelCloseOK, method)
}

// A message that cannot join a batch is published behind the batches in flight.
func TestPublishWindowSingleMessageStaysBehindBatches(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	w.wf.holdCommits()
	w.start()
	w.sendBatch(1, "a", "b")
	w.send("", w.queue, "c", false)
	w.requireNoFrames(100 * time.Millisecond)
	require.Zero(t, w.describe(), "the single message waits for the held batch")

	w.wf.release()
	w.requireAcked(3)
	require.Equal(t, []string{"a", "b", "c"}, w.drain())
}

// A refusal before the log leaves nothing proposed. The window settles first,
// so the batch that was refused is sent behind the one already in the log.
func TestPublishWindowAcceptRefusalIsSentBehindEarlierBatches(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	w.wf.refuseAccept = func(call int) error {
		if call == 2 {
			return clusterraft.ErrBusy
		}
		return nil
	}
	w.wf.holdCommits()
	w.start()
	w.sendBatch(1, "a", "b")
	w.send("", w.queue, "c", false)
	w.send("", w.queue, "d", false)
	w.requireNoFrames(100 * time.Millisecond)
	require.Zero(t, w.describe())

	w.wf.release()
	w.requireAcked(4)
	require.Equal(t, []string{"a", "b", "c", "d"}, w.drain())
}

// A node whose journal has no room left for publish windows keeps one batch
// per connection in flight. The rest wait behind it, not refused, and every
// byte the window held is given back once its batches settle.
func TestPublishWindowKeepsOneBatchWithoutJournalRoom(t *testing.T) {
	var room atomic.Int64
	w := newWindowRig(t, 5, func(wf *windowFake) ClusterSubmitter { return roomWindowFake{windowFake: wf, room: &room} })
	w.wf.holdCommits()
	w.start()
	first := numbered("a", 0, 2)
	w.sendBatch(1, first...)
	require.Positive(t, w.b.windowBytes.Load())
	rest := numbered("b", 0, 6)
	for _, body := range rest {
		w.send("", w.queue, body, false)
	}
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 1, w.wf.inFlight(), "a second batch would pass the journal room")
	_, _, _, submits := w.wf.stats()
	require.Equal(t, 1, submits)

	w.wf.release()
	w.requireAcked(len(first) + len(rest))
	require.Equal(t, append(first, rest...), w.drain(), "every message is stored once, in publish order")
	require.Zero(t, w.b.windowBytes.Load(), "settled batches hold no room")
}

// Without machine version 5 a refusal could not hold later batches back, so
// the connection keeps one batch in flight and never uses ordered submission.
func TestPublishWindowIsOffBelowVersion5(t *testing.T) {
	w := newWindowRig(t, 4, nil)
	w.start()
	for i := range 3 {
		for _, body := range numbered("m", 2*i, 2*i+2) {
			w.send("", w.queue, body, false)
		}
	}
	w.requireAcked(6)
	_, _, _, submits := w.wf.stats()
	require.Zero(t, submits)
	require.Equal(t, numbered("m", 0, 6), w.drain())
}

// The cluster node reads the machine version through the server's machine, which
// wraps the queue machine.
func TestClusterMachineReportsTheAppliedVersion(t *testing.T) {
	m := NewClusterMachine()
	require.Zero(t, m.MachineVersion())
	upgrade, err := clusterqueue.EncodeUpgradeMachine(clusterqueue.MachineVersionPipelines)
	require.NoError(t, err)
	m.Apply(upgrade)
	require.EqualValues(t, clusterqueue.MachineVersionPipelines, m.MachineVersion())
}
