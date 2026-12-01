package server

import (
	"testing"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// A quorum queue is durable, non-exclusive and not auto-delete. RabbitMQ
// checks auto-delete, then exclusive, then durable after the
// transient_nonexcl_queues check (rabbit_quorum_queue.erl declare/2,
// rabbit_queue_type_util.erl), as a 406 on the channel. AMQP declares an
// exclusive queue non-durable (rabbit_channel.erl: Durable = DurableDeclare
// andalso not ExclusiveDeclare). Texts captured from rabbitmq:4.4.0 (pf5
// sprobe Q1-Q10).
func TestQuorumDeclareRefusesUnsupportedProperties(t *testing.T) {
	quorum := map[string]interface{}{"x-queue-type": "quorum"}
	property := func(prop, name string) string {
		return "PRECONDITION_FAILED - invalid property '" + prop + "' for queue '" + name + "' in vhost '/'"
	}
	cases := []struct {
		label string
		m     protocol.QueueDeclareMethod
		text  string
	}{
		{"exclusive", protocol.QueueDeclareMethod{Queue: "q2", Durable: true, Exclusive: true, Arguments: quorum}, property("exclusive-owner", "q2")},
		{"auto-delete", protocol.QueueDeclareMethod{Queue: "q3", Durable: true, AutoDelete: true, Arguments: quorum}, property("auto-delete", "q3")},
		{"transient exclusive", protocol.QueueDeclareMethod{Queue: "q5", Exclusive: true, Arguments: quorum}, property("exclusive-owner", "q5")},
		{"auto-delete exclusive", protocol.QueueDeclareMethod{Queue: "q6", Durable: true, AutoDelete: true, Exclusive: true, Arguments: quorum}, property("auto-delete", "q6")},
		{"auto-delete before a delivery-limit value", protocol.QueueDeclareMethod{Queue: "q10", Durable: true, AutoDelete: true,
			Arguments: map[string]interface{}{"x-queue-type": "quorum", "x-delivery-limit": "x"}}, property("auto-delete", "q10")},
		{"argument before property", protocol.QueueDeclareMethod{Queue: "q9", Durable: true, Exclusive: true,
			Arguments: map[string]interface{}{"x-queue-type": "quorum", "x-max-priority": int32(5)}},
			"PRECONDITION_FAILED - invalid arg 'x-max-priority' for queue 'q9' in vhost '/' of queue type rabbit_quorum_queue"},
	}
	for _, tc := range cases {
		t.Run(tc.label, func(t *testing.T) {
			h := newFrameHarness(t, newPushRuntime(t, true), 10)
			h.start()
			h.sendDeclare(&tc.m)
			h.expectChannelClose(406, tc.text, 50, 10)
			require.False(t, h.queueExists(tc.m.Queue), "the refused declare must not create a queue")
		})
	}

	b := NewClusterBroker(&deadLetterWorkerFixture{})
	_, err := b.DeclareQueue("q4", false, false, false, quorum)
	require.ErrorIs(t, err, broker.ErrTransientNonexclQueuesDenied, "a transient non-exclusive quorum declare is the 541 first")
	_, err = b.DeclareQueue("q7", false, true, false, quorum)
	require.ErrorIs(t, err, broker.ErrTransientNonexclQueuesDenied)
	_, err = b.DeclareQueue("q3", true, true, false, quorum)
	require.ErrorIs(t, err, broker.ErrInvalidQueueProperty)
	b.setPermitTransientNonexclQueues(true)
	_, err = b.DeclareQueue("q4", false, false, false, quorum)
	require.EqualError(t, err, "invalid property 'non-durable' for queue 'q4' in vhost '/'",
		"with transient_nonexcl_queues permitted the quorum check refuses it (rabbit_queue_type_util.erl check_non_durable/1)")
	_, err = b.DeclareQueue("q1", true, false, false, quorum)
	require.NoError(t, err, "a durable quorum queue is declared")
	_, err = b.DeclareQueue("q1", true, false, false, quorum)
	require.NoError(t, err, "and redeclared")
}

// A quorum queue cannot be server-named, and a server-named declare looks its
// type up first: an unknown one is "unknown queue type" (rabbit_channel.erl
// queue.declare, rabbit_amqqueue.erl is_server_named_allowed/1,
// rabbit_queue_type.erl discover/1). The check precedes every other one.
// Texts captured from rabbitmq:4.4.0 (pf5 sprobe Q8, N1, N3, N4).
func TestServerNamedDeclareNeedsAClassicQueue(t *testing.T) {
	cases := []struct {
		label string
		args  map[string]interface{}
		excl  bool
		text  string
	}{
		{"quorum", map[string]interface{}{"x-queue-type": "quorum"}, false, "PRECONDITION_FAILED - Cannot declare a server-named queue for type rabbit_quorum_queue"},
		{"exclusive quorum", map[string]interface{}{"x-queue-type": "quorum"}, true, "PRECONDITION_FAILED - Cannot declare a server-named queue for type rabbit_quorum_queue"},
		{"unknown", map[string]interface{}{"x-queue-type": "bogus"}, true, "PRECONDITION_FAILED - unknown queue type 'bogus'"},
	}
	for _, tc := range cases {
		t.Run(tc.label, func(t *testing.T) {
			h := newFrameHarness(t, newPushRuntime(t, true), 10)
			h.start()
			h.sendDeclare(&protocol.QueueDeclareMethod{Durable: true, Exclusive: tc.excl, Arguments: tc.args})
			h.expectChannelClose(406, tc.text, 50, 10)
		})
	}
	for _, queueType := range []string{"classic", ""} {
		h := newFrameHarness(t, newPushRuntime(t, true), 10)
		h.start()
		h.sendDeclare(&protocol.QueueDeclareMethod{Durable: true, Exclusive: true, Arguments: map[string]interface{}{"x-queue-type": queueType}})
		require.True(t, h.queueExists(h.expectDeclareOK()), "x-queue-type %q", queueType)
	}
}
