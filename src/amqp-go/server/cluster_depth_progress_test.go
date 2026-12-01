package server

import (
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// A complete burst already buffered by an active ordered publisher waits for
// queue headroom even when it has no older flight to settle. Successful
// consumption wakes that admission directly; depth reservations remain the
// authority on how much of the released room concurrent publishers may use.
func TestPublishWindowDepthAdmissionWakesOnConsumerProgress(t *testing.T) {
	const (
		queue         = "q"
		bodyBytes     = 64 << 10
		batchMessages = 2
	)

	broker := NewClusterBroker(newWindowRuntime())
	clock := &depthClock{}
	broker.depth.clock = clock.now
	server := &Server{Broker: broker}
	producer, _ := newPipeConnWithFrames(t)
	t.Cleanup(func() { close(producer.Done) })
	runtime := server.runtimeFor(producer)
	t.Cleanup(runtime.leaseCancel)
	window := newClusterPublishWindow()
	burst := &clusterPublishBurst{
		server:    server,
		broker:    broker,
		conn:      producer,
		channelID: 1,
		window:    window,
		items:     make([]clusterPublishItem, batchMessages),
	}
	for i := range burst.items {
		burst.items[i].message = &protocol.Message{Body: make([]byte, bodyBytes)}
		burst.wireBytes += 4 + len(burst.items[i].message.Body)
	}
	require.Zero(t, window.pending(), "the buffered burst has no older flight whose completion could wake it")

	wirePerMessage := burst.wireBytes / len(burst.items)
	full := uint64(clusterDepthHWMBytes/wirePerMessage) + 1
	require.True(t, broker.depth.observePublish(queue, depthOf(full, 1), wirePerMessage, 1))
	require.False(t, producer.HasActiveConsumer())

	type admission struct {
		ok  bool
		err error
	}
	admitted := make(chan admission, 1)
	go func() {
		ok, err := window.reserveDepth(burst, queue)
		admitted <- admission{ok: ok, err: err}
	}()
	require.Eventually(t, producer.DepthBackpressure.Load, time.Second, time.Millisecond,
		"the active publisher never entered its depth wait")
	select {
	case result := <-admitted:
		require.NoError(t, result.err)
		t.Fatalf("an active publisher admitted a buffered batch at full depth (ok=%v)", result.ok)
	default:
	}

	// Three consumed bodies leave room for this burst but not two. The queue is
	// still far above the legacy half-byte low mark.
	ready := full - 3
	require.Greater(t, float64(ready*uint64(wirePerMessage)), float64(clusterDepthLowBytes))
	headroom := clusterDepthHWMBytes - int(ready)*wirePerMessage
	require.Greater(t, headroom, burst.wireBytes)
	require.LessOrEqual(t, headroom, 2*burst.wireBytes)
	broker.depth.observeDrain(queue, ready)

	select {
	case result := <-admitted:
		require.NoError(t, result.err)
		require.True(t, result.ok)
	case <-time.After(time.Second):
		t.Fatal("consumer progress did not wake depth admission for the buffered batch")
	}
	require.Equal(t, queue, burst.reservedQueue)
	require.Equal(t, batchMessages, burst.reservedMessages)
	require.Equal(t, burst.wireBytes, burst.reservedBytes)

	require.False(t, broker.depth.reserve(queue, batchMessages, burst.wireBytes, false),
		"a separate active publisher cannot reserve the same byte headroom")
}

func TestPublishWindowDepthAdmissionEndsWithConnection(t *testing.T) {
	const (
		queue     = "q"
		bodyBytes = 64 << 10
	)
	broker := NewClusterBroker(newWindowRuntime())
	clock := &depthClock{}
	broker.depth.clock = clock.now
	server := &Server{Broker: broker}
	producer := protocol.NewConnection(nil)
	disconnect := sync.OnceFunc(func() { close(producer.Done) })
	t.Cleanup(disconnect)
	runtime := server.runtimeFor(producer)
	t.Cleanup(runtime.leaseCancel)
	window := newClusterPublishWindow()
	burst := &clusterPublishBurst{
		server:    server,
		broker:    broker,
		conn:      producer,
		channelID: 1,
		window:    window,
		items: []clusterPublishItem{{
			message: &protocol.Message{Body: make([]byte, bodyBytes)},
		}},
		wireBytes: 4 + bodyBytes,
	}
	full := uint64(clusterDepthHWMBytes/burst.wireBytes) + 1
	require.True(t, broker.depth.observePublish(queue, depthOf(full, 1), burst.wireBytes, 1))

	type admission struct {
		ok  bool
		err error
	}
	done := make(chan admission, 1)
	go func() {
		ok, err := window.reserveDepth(burst, queue)
		done <- admission{ok: ok, err: err}
	}()
	require.Eventually(t, producer.DepthBackpressure.Load, time.Second, time.Millisecond,
		"the active publisher never entered its depth wait")
	require.True(t, broker.depth.idle(), "a waiting burst must not hold a depth reservation")

	disconnect()
	select {
	case result := <-done:
		require.NoError(t, result.err)
		require.False(t, result.ok)
	case <-time.After(time.Second):
		t.Fatal("connection close did not release the active publisher's depth wait")
	}
	require.Zero(t, burst.reservedMessages)
	require.Zero(t, burst.reservedBytes)
	require.True(t, broker.depth.idle(), "canceled admission left a depth reservation behind")
}
