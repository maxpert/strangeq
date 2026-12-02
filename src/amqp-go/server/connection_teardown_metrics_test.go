package server

// Connection teardown must keep the entity gauges/counters
// honest.
//
//  * cleanupConnection tore down still-open channels and moved the
//    entity delta, but never called RecordChannelClosed, so
//    amqp_channels_total stayed permanently high after any connection dropped
//    with channels open.
//  * cleanupConnection deleted exclusive queues owned by the
//    connection but never called RecordQueueDeleted, so
//    amqp_queues_deleted_total under-reported.
//
// Both tests use a REAL listener and a raw AMQP client, and bound the wait with
// require.Eventually (the teardown runs on the connection goroutine).

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/metrics"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// declareExclusiveQueue issues queue.declare with exclusive=true and awaits
// declare-ok. The queue is then owned by the connection for teardown.
func (r *rawAMQP) declareExclusiveQueue(ch uint16, name string) {
	r.t.Helper()
	m := &protocol.QueueDeclareMethod{Queue: name, Exclusive: true}
	data, err := m.Serialize()
	require.NoError(r.t, err)
	r.send(ch, 50, 10, data)
	r.expectMethodCh(ch, 50, 11) // queue.declare-ok
}

func TestConnectionTeardown_ReclaimsChannelsGauge(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := metrics.NewCollectorWithRegistry(reg, "amqp")

	_, addr := startWireServer(t, nil, func(s *Server) { s.MetricsCollector = c })

	cli := dialRaw(t, addr)
	cli.handshake("guest", "guest", 2047, 0)
	cli.openChannel(1)
	cli.openChannel(2)

	require.Equal(t, 2.0, testutil.ToFloat64(c.ChannelsCreated))
	require.Equal(t, 2.0, testutil.ToFloat64(c.ChannelsTotal))

	// Drop the socket without a clean connection.close.
	_ = cli.c.Close()

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(c.ChannelsTotal) == 0
	}, 5*time.Second, 10*time.Millisecond,
		"amqp_channels_total must return to 0 after connection teardown (leaked channel gauge)")

	created := testutil.ToFloat64(c.ChannelsCreated)
	closed := testutil.ToFloat64(c.ChannelsClosed)
	require.Equal(t, created, closed,
		"created - closed delta must be 0 after the connection's channels are torn down")
}

func TestConnectionTeardown_CountsExclusiveQueueDelete(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := metrics.NewCollectorWithRegistry(reg, "amqp")

	_, addr := startWireServer(t, nil, func(s *Server) { s.MetricsCollector = c })

	cli := dialRaw(t, addr)
	cli.handshake("guest", "guest", 2047, 0)
	cli.openChannel(1)
	cli.declareExclusiveQueue(1, "excl-reclaim-q")

	require.Equal(t, 0.0, testutil.ToFloat64(c.QueuesDeleted))

	_ = cli.c.Close()

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(c.QueuesDeleted) == 1
	}, 5*time.Second, 10*time.Millisecond,
		"tearing down an exclusive queue at connection close must count one queue deletion")
}

// A clean connection.close/close-ok ends with the server closing its own
// socket under the reader's blocked read ("use of closed network connection").
// That is a normal disconnect: it must not log at error level (zap attaches a
// stack trace there) nor count a connection read error. The client keeps its
// socket open until the server has closed, so the reader sees net.ErrClosed,
// not EOF.
func TestCleanCloseIsNotAReadError(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := metrics.NewCollectorWithRegistry(reg, "amqp")
	core, logs := observer.New(zapcore.DebugLevel)

	srv, addr := startWireServer(t, nil, func(s *Server) {
		s.MetricsCollector = c
		s.Log = zap.New(core)
	})

	cli := dialRaw(t, addr)
	cli.handshake("guest", "guest", 2047, 0)
	cli.openChannel(1)
	closeMethod, err := (&protocol.ConnectionCloseMethod{ReplyCode: 200, ReplyText: "bye"}).Serialize()
	require.NoError(t, err)
	cli.send(0, 10, 50, closeMethod)
	cli.expectMethod(10, 51) // connection.close-ok
	cli.expectEOF()          // the server closed first
	require.Eventually(t, func() bool { return wireConnCount(srv) == 0 },
		5*time.Second, 10*time.Millisecond, "connection torn down")

	require.Eventually(t, func() bool {
		return logs.FilterMessage("Connection socket closed locally").Len() == 1
	}, 5*time.Second, 10*time.Millisecond, "the reader logs the local close at debug level")
	require.Equal(t, zapcore.DebugLevel, logs.FilterMessage("Connection socket closed locally").All()[0].Level)
	for _, e := range logs.All() {
		require.Less(t, e.Level, zapcore.WarnLevel, "a clean close logged %q at %s", e.Message, e.Level)
	}
	require.Equal(t, 0.0, testutil.ToFloat64(c.ConnectionErrorsTotal.WithLabelValues("read")),
		"a clean close is not a connection read error")
	_ = cli.c.Close()
}
