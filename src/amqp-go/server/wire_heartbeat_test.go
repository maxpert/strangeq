package server

import (
	"fmt"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// TestWire_HeartbeatZero_ConnectionSurvives checks that a connection negotiated to heartbeat=0 must
// NOT be torn down right after the handshake (the heartbeat sender must not close its done channel
// immediately when hb == 0, because the teardown select treats that as a trigger).
func TestWire_HeartbeatZero_ConnectionSurvives(t *testing.T) {
	srv, addr := startWireServer(t, func(cfg *config.AMQPConfig) {
		cfg.Network.HeartbeatIntervalMS = 0
	}, nil)

	conn, err := amqp.DialConfig("amqp://guest:guest@"+addr+"/", amqp.Config{Heartbeat: 0})
	require.NoError(t, err)
	defer conn.Close()

	closeCh := conn.NotifyClose(make(chan *amqp.Error, 1))

	ch, err := conn.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare("hb-q", false, true, false, false, nil)
	require.NoError(t, err)

	for i := 0; i < 11; i++ {
		body := fmt.Sprintf("hb-%d", i)
		require.NoError(t, ch.Publish("", "hb-q", false, false, amqp.Publishing{Body: []byte(body)}))
		msg, ok, err := ch.Get("hb-q", true)
		require.NoError(t, err)
		require.True(t, ok, "get %d", i)
		require.Equal(t, body, string(msg.Body))
		time.Sleep(200 * time.Millisecond)
	}

	assert.False(t, conn.IsClosed(), "hb=0 connection must survive")
	select {
	case e := <-closeCh:
		t.Fatalf("hb=0 connection closed unexpectedly: %v", e)
	default:
	}
	assert.Equal(t, 1, wireConnCount(srv))
}

// TestWire_HeartbeatSubSecond_RoundsUp checks that HeartbeatIntervalMS converts to whole seconds,
// rounding UP so a positive sub-second setting never becomes 0 (disabled).
func TestWire_HeartbeatSubSecond_RoundsUp(t *testing.T) {
	srv := &Server{Log: zap.NewNop(), Config: config.DefaultConfig()}
	cases := []struct {
		ms   int64
		want uint16
	}{
		{500, 1},
		{1500, 2},
		{0, 0},
		{-1, 0},
		{1e12, 65535},
		{1000, 1},
		{60000, 60},
	}
	for _, c := range cases {
		srv.Config.Network.HeartbeatIntervalMS = c.ms
		assert.Equal(t, c.want, srv.serverHeartbeatSeconds(), "ms=%d", c.ms)
	}

	// The tune frame carries the rounded-up value.
	srv.Config.Network.HeartbeatIntervalMS = 500
	srv.MetricsCollector = &NoOpMetricsCollector{}
	conn, frameCh := newPipeConnWithFrames(t)
	require.NoError(t, srv.sendConnectionTune(conn))
	_, _, payload := nextMethodFrame(t, frameCh)
	tune := &protocol.ConnectionTuneMethod{}
	require.NoError(t, tune.Deserialize(payload))
	assert.Equal(t, uint16(1), tune.Heartbeat)
}

// TestWire_HeartbeatClientZeroHonored checks that the server honors a client's tune-ok heartbeat of
// 0 instead of forcing its own value. AMQP 0-9-1 defines that field as "the delay the client wants;
// zero means the client does not want a heartbeat".
func TestWire_HeartbeatClientZeroHonored(t *testing.T) {
	srv, addr := startWireServer(t, func(cfg *config.AMQPConfig) {
		cfg.Network.HeartbeatIntervalMS = 60000 // server proposes 60s
	}, nil)

	r := dialRaw(t, addr)
	r.handshake("guest", "guest", 0, 0) // client asks for NO heartbeats

	require.Eventually(t, func() bool {
		c := wireServerConn(srv)
		return c != nil && c.HeartbeatSec.Load() == 0
	}, 2*time.Second, 10*time.Millisecond, "negotiated heartbeat must be the client's 0")

	// No heartbeat frame may arrive (heartbeats disabled).
	r.expectSilence(300 * time.Millisecond)
}

// TestWire_HeartbeatNegotiation_ClientValueWins covers the negotiation rule directly:
// negotiatedHeartbeat := clientHeartbeat.
func TestWire_HeartbeatNegotiation_ClientValueWins(t *testing.T) {
	srv, addr := startWireServer(t, func(cfg *config.AMQPConfig) {
		cfg.Network.HeartbeatIntervalMS = 60000
	}, nil)

	r := dialRaw(t, addr)
	r.handshake("guest", "guest", 0, 7) // client wants 7s

	require.Eventually(t, func() bool {
		c := wireServerConn(srv)
		return c != nil && c.HeartbeatSec.Load() == 7
	}, 2*time.Second, 10*time.Millisecond)
}
