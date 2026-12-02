package server

import (
	"testing"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// queue.delete if-empty / if-unused and exchange.delete if-unused refusals
// close the channel with 406, in RabbitMQ 4.4's words, and keep the
// connection. Live, pf8-rmq (rabbitmq:4.4.0): "PRECONDITION_FAILED - queue
// 'pf8-ifempty' in vhost '/' not empty" and "PRECONDITION_FAILED - exchange
// 'pf8-ifunused' in vhost '/' in use", connection open.
func TestDeleteRefusalsCloseTheChannelInRabbitMQWords(t *testing.T) {
	for _, tc := range []struct {
		name          string
		class, method uint16
		request       interface{ Serialize() ([]byte, error) }
		text          string
	}{
		{"queue_if_empty", 50, 40, &protocol.QueueDeleteMethod{Queue: "q", IfEmpty: true},
			"PRECONDITION_FAILED - queue 'q' in vhost '/' not empty"},
		{"queue_if_unused", 50, 40, &protocol.QueueDeleteMethod{Queue: "q", IfUnused: true},
			"PRECONDITION_FAILED - queue 'q' in vhost '/' in use"},
		{"exchange_if_unused", 40, 20, &protocol.ExchangeDeleteMethod{Exchange: "x", IfUnused: true},
			"PRECONDITION_FAILED - exchange 'x' in vhost '/' in use"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFrameHarness(t, (&settleRuntime{}).noCapabilities(), 10)
			h.declare("q", nil)
			h.publish("q", "m0")
			require.NoError(t, h.b.DeclareExchange("x", "direct", true, false, false, nil))
			require.NoError(t, h.b.BindQueue("q", "x", "k", nil))
			h.start()
			if tc.name == "queue_if_unused" {
				h.consume("q", "c1")
				h.deliveries(1)
			}
			h.sendMethod(tc.class, tc.method, tc.request)
			class, method, payload := nextMethodFrame(t, h.out)
			require.Equal(t, [2]uint16{20, protocol.ChannelClose}, [2]uint16{class, method}, "a channel error, not a connection error")
			closeMethod := &protocol.ConnectionCloseMethod{}
			require.NoError(t, closeMethod.Deserialize(payload))
			require.EqualValues(t, 406, closeMethod.ReplyCode)
			require.Equal(t, tc.text, closeMethod.ReplyText)
			require.Equal(t, [2]uint16{tc.class, tc.method}, [2]uint16{closeMethod.ClassID, closeMethod.MethodID})
			require.False(t, h.conn.Closed.Load(), "the connection stays open")
			require.True(t, h.queueExists("q"), "the refused delete leaves the queue")
		})
	}
}
