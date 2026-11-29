package server

import (
	"context"
	"testing"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestClusterBurstRoutesThroughExchangeToExchangeBinding(t *testing.T) {
	state := &localClusterMachine{}
	var batchSubmits int
	b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
		if cmd, err := clusterqueue.DecodeCommand(wire); err == nil && cmd.Kind == clusterqueue.PublishBatch {
			batchSubmits++
		}
		return state.Submit(ctx, key, wire)
	}))

	const (
		src = "burst.e2e.src"
		dst = "burst.e2e.dst"
		q   = "burst.e2e.q"
		key = "orders"
	)
	require.NoError(t, b.DeclareExchange(src, "direct", true, false, false, nil))
	require.NoError(t, b.DeclareExchange(dst, "direct", true, false, false, nil))
	_, err := b.DeclareQueue(q, true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.BindExchange(dst, src, key, nil))
	require.NoError(t, b.BindQueue(q, dst, key, nil))

	srv := &Server{Broker: b, Log: zap.NewNop(), Config: config.DefaultConfig()}
	conn, output := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)
	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}

	for _, body := range []string{"one", "two", "three"} {
		require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage(src, key, body), burst))
	}
	require.Len(t, burst.items, 3)
	require.NoError(t, burst.flush())
	require.Equal(t, 1, batchSubmits, "E2E burst must publish via a single PublishBatch")

	class, method, payload := nextMethodFrame(t, output)
	require.EqualValues(t, 60, class)
	require.EqualValues(t, protocol.BasicAck, method)
	ack := &protocol.BasicAckMethod{}
	require.NoError(t, ack.Deserialize(payload))
	require.EqualValues(t, 3, ack.DeliveryTag)
	require.True(t, ack.Multiple)
	require.EqualValues(t, 3, ch.ConfirmContig())

	for _, want := range []string{"one", "two", "three"} {
		msg, _, _, err := b.GetMessageForGetOwned(q, true, "audit")
		require.NoError(t, err)
		require.NotNil(t, msg)
		require.Equal(t, want, string(msg.Body))
	}
	msg, _, _, err := b.GetMessageForGetOwned(q, true, "audit")
	require.NoError(t, err)
	require.Nil(t, msg)
}

func TestClusterBurstFallsBackToAlternateExchange(t *testing.T) {
	state := &localClusterMachine{}
	var batchSubmits int
	b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
		if cmd, err := clusterqueue.DecodeCommand(wire); err == nil && cmd.Kind == clusterqueue.PublishBatch {
			batchSubmits++
		}
		return state.Submit(ctx, key, wire)
	}))

	const (
		ae      = "burst.ae.fallback"
		primary = "burst.ae.primary"
		q       = "burst.ae.q"
		key     = "unmatched"
	)
	require.NoError(t, b.DeclareExchange(ae, "fanout", true, false, true, nil))
	require.NoError(t, b.DeclareExchange(primary, "direct", true, false, false, map[string]interface{}{
		"alternate-exchange": ae,
	}))
	_, err := b.DeclareQueue(q, true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.BindQueue(q, ae, "", nil))

	srv := &Server{Broker: b, Log: zap.NewNop(), Config: config.DefaultConfig()}
	conn, output := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)
	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}

	for _, body := range []string{"a", "b", "c"} {
		require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage(primary, key, body), burst))
	}
	require.Len(t, burst.items, 3)
	require.NoError(t, burst.flush())
	require.Equal(t, 1, batchSubmits, "alternate-exchange burst must publish via a single PublishBatch")

	class, method, payload := nextMethodFrame(t, output)
	require.EqualValues(t, 60, class)
	require.EqualValues(t, protocol.BasicAck, method)
	ack := &protocol.BasicAckMethod{}
	require.NoError(t, ack.Deserialize(payload))
	require.EqualValues(t, 3, ack.DeliveryTag)
	require.True(t, ack.Multiple)
	require.EqualValues(t, 3, ch.ConfirmContig())

	for _, want := range []string{"a", "b", "c"} {
		msg, _, _, err := b.GetMessageForGetOwned(q, true, "audit")
		require.NoError(t, err)
		require.NotNil(t, msg)
		require.Equal(t, want, string(msg.Body))
	}
	msg, _, _, err := b.GetMessageForGetOwned(q, true, "audit")
	require.NoError(t, err)
	require.Nil(t, msg)
}

func TestClusterBurstE2EToHeadersExchangeFallsBackToPerMessageRouting(t *testing.T) {
	state := &localClusterMachine{}
	b := NewClusterBroker(state)

	const (
		src   = "burst.e2e.hdr.src"
		hdr   = "burst.e2e.hdr.dst"
		qRed  = "burst.e2e.hdr.red"
		qBlue = "burst.e2e.hdr.blue"
		key   = "events"
	)
	require.NoError(t, b.DeclareExchange(src, "direct", true, false, false, nil))
	require.NoError(t, b.DeclareExchange(hdr, "headers", true, false, false, nil))
	_, err := b.DeclareQueue(qRed, true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue(qBlue, true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.BindExchange(hdr, src, key, nil))
	require.NoError(t, b.BindQueue(qRed, hdr, "", map[string]interface{}{"x-match": "all", "color": "red"}))
	require.NoError(t, b.BindQueue(qBlue, hdr, "", map[string]interface{}{"x-match": "all", "color": "blue"}))

	srv := &Server{Broker: b, Log: zap.NewNop(), Config: config.DefaultConfig()}
	conn, output := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)
	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}

	first := makeDurablePendingMessage(src, key, "first")
	first.Header.Headers = map[string]interface{}{"color": "red"}
	second := makeDurablePendingMessage(src, key, "second")
	second.Header.Headers = map[string]interface{}{"color": "blue"}

	require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, first, burst))
	require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, second, burst))
	require.Len(t, burst.items, 2)
	require.NoError(t, burst.flush())

	var acked uint64
	for acked < 2 {
		class, method, payload := nextMethodFrame(t, output)
		require.EqualValues(t, 60, class)
		require.EqualValues(t, protocol.BasicAck, method)
		ack := &protocol.BasicAckMethod{}
		require.NoError(t, ack.Deserialize(payload))
		acked = ack.DeliveryTag
	}
	require.EqualValues(t, 2, ch.ConfirmContig())

	msg, _, _, err := b.GetMessageForGetOwned(qRed, true, "audit")
	require.NoError(t, err)
	require.NotNil(t, msg)
	require.Equal(t, "first", string(msg.Body))
	msg, _, _, err = b.GetMessageForGetOwned(qRed, true, "audit")
	require.NoError(t, err)
	require.Nil(t, msg)

	msg, _, _, err = b.GetMessageForGetOwned(qBlue, true, "audit")
	require.NoError(t, err)
	require.NotNil(t, msg)
	require.Equal(t, "second", string(msg.Body))
	msg, _, _, err = b.GetMessageForGetOwned(qBlue, true, "audit")
	require.NoError(t, err)
	require.Nil(t, msg)
}

func TestClusterBurstRejectPublishMaxLengthCommitsPrefixAndNacksOverflow(t *testing.T) {
	state := &localClusterMachine{}
	var batchSubmits int
	b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, wire []byte) ([]byte, error) {
		if cmd, err := clusterqueue.DecodeCommand(wire); err == nil && cmd.Kind == clusterqueue.PublishBatch {
			batchSubmits++
		}
		return state.Submit(ctx, key, wire)
	}))

	const (
		bounded = "burst.maxlen.bounded"
		healthy = "burst.maxlen.healthy"
	)
	_, err := b.DeclareQueue(bounded, true, false, false, map[string]interface{}{
		"x-max-length": int64(2),
		"x-overflow":   "reject-publish",
	})
	require.NoError(t, err)
	_, err = b.DeclareQueue(healthy, true, false, false, nil)
	require.NoError(t, err)

	spy := &wireSpy{}
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: config.DefaultConfig(), MetricsCollector: spy}
	conn, output := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)
	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}

	for _, body := range []string{"m1", "m2", "m3", "m4"} {
		require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage("", bounded, body), burst))
	}
	require.Len(t, burst.items, 4)
	require.NoError(t, burst.flush(), "partial max-length refusal must not error or kill the connection")
	require.False(t, conn.Closed.Load())
	require.Equal(t, 1, batchSubmits)

	// Committed prefix: tags 1..2 acked.
	class, method, payload := nextMethodFrame(t, output)
	require.EqualValues(t, 60, class)
	require.EqualValues(t, protocol.BasicAck, method)
	ack := &protocol.BasicAckMethod{}
	require.NoError(t, ack.Deserialize(payload))
	require.EqualValues(t, 2, ack.DeliveryTag)
	require.True(t, ack.Multiple)

	// Refused overflow suffix: tags 3 and 4 nacked individually.
	for _, wantTag := range []uint64{3, 4} {
		class, method, payload = nextMethodFrame(t, output)
		require.EqualValues(t, 60, class)
		require.EqualValues(t, protocol.BasicNack, method)
		nack := &protocol.BasicNackMethod{}
		require.NoError(t, nack.Deserialize(payload))
		require.Equal(t, wantTag, nack.DeliveryTag)
		require.False(t, nack.Multiple)
		require.False(t, nack.Requeue)
	}
	require.EqualValues(t, 4, ch.ConfirmContig())
	require.EqualValues(t, 2, spy.pubRefusedMaxLen.Load())

	for _, want := range []string{"m1", "m2"} {
		msg, _, _, err := b.GetMessageForGetOwned(bounded, true, "audit")
		require.NoError(t, err)
		require.NotNil(t, msg)
		require.Equal(t, want, string(msg.Body))
	}
	msg, _, _, err := b.GetMessageForGetOwned(bounded, true, "audit")
	require.NoError(t, err)
	require.Nil(t, msg)

	// Channel and connection remain healthy for subsequent publishes.
	require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage("", healthy, "after"), burst))
	require.NoError(t, burst.flush())
	class, method, payload = nextMethodFrame(t, output)
	require.EqualValues(t, 60, class)
	require.EqualValues(t, protocol.BasicAck, method)
	afterAck := &protocol.BasicAckMethod{}
	require.NoError(t, afterAck.Deserialize(payload))
	require.EqualValues(t, 5, afterAck.DeliveryTag)
	require.False(t, conn.Closed.Load())
}

func TestClusterBurstRejectPublishZeroPrefixNacksAllWithoutClosing(t *testing.T) {
	state := &localClusterMachine{}
	b := NewClusterBroker(state)

	const bounded = "burst.maxlen.full"
	_, err := b.DeclareQueue(bounded, true, false, false, map[string]interface{}{
		"x-max-length": int64(1),
		"x-overflow":   "reject-publish",
	})
	require.NoError(t, err)
	require.NoError(t, b.PublishMessage("", bounded, &protocol.Message{Body: []byte("occupy"), DeliveryMode: 2}))

	srv := &Server{Broker: b, Log: zap.NewNop(), Config: config.DefaultConfig()}
	conn, output := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)
	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}

	for _, body := range []string{"x1", "x2"} {
		require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage("", bounded, body), burst))
	}
	require.Len(t, burst.items, 2)
	require.NoError(t, burst.flush())
	require.False(t, conn.Closed.Load())

	for _, wantTag := range []uint64{1, 2} {
		class, method, payload := nextMethodFrame(t, output)
		require.EqualValues(t, 60, class)
		require.EqualValues(t, protocol.BasicNack, method)
		nack := &protocol.BasicNackMethod{}
		require.NoError(t, nack.Deserialize(payload))
		require.Equal(t, wantTag, nack.DeliveryTag)
		require.False(t, nack.Multiple)
		require.False(t, nack.Requeue)
	}
	require.EqualValues(t, 2, ch.ConfirmContig())

	msg, _, _, err := b.GetMessageForGetOwned(bounded, true, "audit")
	require.NoError(t, err)
	require.NotNil(t, msg)
	require.Equal(t, "occupy", string(msg.Body))
	msg, _, _, err = b.GetMessageForGetOwned(bounded, true, "audit")
	require.NoError(t, err)
	require.Nil(t, msg)
}
