package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// RabbitMQ 4.4 refuses to create a non-durable, non-exclusive queue unless
// deprecated_features.permit.transient_nonexcl_queues = true. Sources (tag v4.4.0):
//   - deps/rabbit/src/rabbit_amqqueue.erl: transient_nonexcl_queues is
//     denied_by_default; declare/7 runs is_queue_args_combination_permitted
//     (not Durable andalso not Exclusive) and returns
//     {protocol_error, internal_error, "~ts", [Warning]}.
//   - deps/rabbit/src/rabbit_channel.erl: only the not_found branch of a
//     non-passive queue.declare reaches rabbit_amqqueue:declare; an existing
//     queue goes through assert_equivalence first, and a passive declare never
//     declares.
//   - deps/rabbit_common/src/rabbit_binary_generator.erl: internal_error is a
//     connection close, reply text "~ts - ~ts" capped at 255 characters.

// rmqTransientNonexclDeniedText is the connection.close reply text captured
// from rabbitmq:4.4.0 (stock image, no config): 255 characters, the warning
// cut by io_lib chars_limit and ended with "...".
const rmqTransientNonexclDeniedText = "INTERNAL_ERROR - Feature `transient_nonexcl_queues` is deprecated.\n" +
	"By default, this feature is not permitted anymore.\n" +
	"The feature will be removed from a future major RabbitMQ version, regardless of the configuration; actual version to be determined.\n" +
	"To..."

func (h *frameHarness) sendDeclare(m *protocol.QueueDeclareMethod) {
	h.t.Helper()
	h.sendMethod(50, protocol.QueueDeclare, m)
}

func (h *frameHarness) expectConnectionCloseText(code uint16, text string, classID, methodID uint16) {
	h.t.Helper()
	class, method, payload := nextMethodFrame(h.t, h.out)
	require.EqualValues(h.t, 10, class, "connection class")
	require.EqualValues(h.t, protocol.ConnectionClose, method, "connection.close")
	closeMethod := &protocol.ConnectionCloseMethod{}
	require.NoError(h.t, closeMethod.Deserialize(payload))
	require.EqualValues(h.t, code, closeMethod.ReplyCode, "reply code")
	require.Equal(h.t, text, closeMethod.ReplyText, "reply text")
	require.EqualValues(h.t, classID, closeMethod.ClassID, "class id")
	require.EqualValues(h.t, methodID, closeMethod.MethodID, "method id")
}

// expectDeclareOK reads a queue.declare-ok and returns the queue name it carries.
func (h *frameHarness) expectDeclareOK() string {
	h.t.Helper()
	payload := h.expectMethod(50, 11)
	require.NotEmpty(h.t, payload)
	n := int(payload[0])
	require.GreaterOrEqual(h.t, len(payload), 1+n)
	return string(payload[1 : 1+n])
}

func (h *frameHarness) queueExists(name string) bool {
	h.t.Helper()
	_, err := h.b.describe(context.Background(), name)
	if errors.Is(err, clusterqueue.ErrQueueNotFound) {
		return false
	}
	require.NoError(h.t, err)
	return true
}

// Every refused shape: durable=false and exclusive=false, whatever auto-delete,
// name or no-wait say. RabbitMQ's predicate reads only Durable and Exclusive.
func TestTransientNonexcl_DeclareIsConnectionError(t *testing.T) {
	cases := []struct {
		label string
		m     protocol.QueueDeclareMethod
	}{
		{"named", protocol.QueueDeclareMethod{Queue: "tq"}},
		{"auto-delete", protocol.QueueDeclareMethod{Queue: "tq", AutoDelete: true}},
		{"server-named", protocol.QueueDeclareMethod{Queue: ""}},
		{"no-wait", protocol.QueueDeclareMethod{Queue: "tq", NoWait: true}},
	}
	for _, tc := range cases {
		t.Run(tc.label, func(t *testing.T) {
			h := newFrameHarness(t, newPushRuntime(t, true), 10)
			h.start()
			h.sendDeclare(&tc.m)
			h.expectConnectionCloseText(541, rmqTransientNonexclDeniedText, 50, 10)
			if tc.m.Queue != "" {
				require.False(t, h.queueExists(tc.m.Queue), "the refused declare must not create a queue")
			}
		})
	}
}

// Durable or exclusive queues are untouched by the deprecation.
func TestTransientNonexcl_DurableOrExclusiveDeclareSucceeds(t *testing.T) {
	cases := []struct {
		label string
		m     protocol.QueueDeclareMethod
	}{
		{"durable", protocol.QueueDeclareMethod{Queue: "dq", Durable: true}},
		{"exclusive", protocol.QueueDeclareMethod{Queue: "xq", Exclusive: true}},
		{"durable-exclusive", protocol.QueueDeclareMethod{Queue: "dxq", Durable: true, Exclusive: true}},
		{"exclusive-server-named", protocol.QueueDeclareMethod{Exclusive: true, AutoDelete: true}},
	}
	for _, tc := range cases {
		t.Run(tc.label, func(t *testing.T) {
			h := newFrameHarness(t, newPushRuntime(t, true), 10)
			h.start()
			h.sendDeclare(&tc.m)
			name := h.expectDeclareOK()
			require.True(t, h.queueExists(name), "queue %q declared", name)
		})
	}
}

// A non-passive transient declare of an EXISTING queue never reaches the
// deprecation check: RabbitMQ runs assert_equivalence on the existing queue,
// so a durable queue answers 406 inequivalent durable, not 541.
func TestTransientNonexcl_RedeclareOfExistingDurableIs406(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.declare("jobs", nil)
	h.start()
	h.sendDeclare(&protocol.QueueDeclareMethod{Queue: "jobs"})
	h.expectChannelClose(406, "PRECONDITION_FAILED - inequivalent arg 'durable'", 50, 10)
}

// Argument validation (406) precedes the deprecation check: rabbit_amqqueue
// declare/7 calls check_declare_arguments before is_queue_args_combination_permitted.
func TestTransientNonexcl_InvalidArgumentIs406First(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.start()
	h.sendDeclare(&protocol.QueueDeclareMethod{Queue: "tq", Arguments: map[string]interface{}{"x-max-length": "abc"}})
	h.expectChannelClose(406, "PRECONDITION_FAILED", 50, 10)
}

// A passive declare is read-only and never checked: an absent queue is still 404.
func TestTransientNonexcl_PassiveDeclareIsNotChecked(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.declare("jobs", nil)
	h.start()
	h.sendDeclare(&protocol.QueueDeclareMethod{Queue: "jobs", Passive: true})
	require.Equal(t, "jobs", h.expectDeclareOK())
	h.sendDeclare(&protocol.QueueDeclareMethod{Queue: "absent", Passive: true})
	h.expectChannelClose(404, "NOT_FOUND", 50, 10)
}

// deprecated_features.permit.transient_nonexcl_queues = true restores the declare,
// and a redeclare of the permitted queue is an ordinary equivalent redeclare.
func TestTransientNonexcl_PermitAllowsDeclare(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.b.setPermitTransientNonexclQueues(true)
	h.start()
	h.sendDeclare(&protocol.QueueDeclareMethod{Queue: "tq"})
	require.Equal(t, "tq", h.expectDeclareOK())
	h.sendDeclare(&protocol.QueueDeclareMethod{Queue: "tq"})
	require.Equal(t, "tq", h.expectDeclareOK())
	require.True(t, h.queueExists("tq"))
}

// A queue created while permitted stays redeclarable after the permit is
// withdrawn: the check only guards creation (rabbit_channel.erl not_found branch).
func TestTransientNonexcl_ExistingTransientRedeclareIsNotChecked(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.b.setPermitTransientNonexclQueues(true)
	_, err := h.b.DeclareQueue("tq", false, false, false, nil)
	require.NoError(t, err)
	h.b.setPermitTransientNonexclQueues(false)
	h.start()
	h.sendDeclare(&protocol.QueueDeclareMethod{Queue: "tq"})
	require.Equal(t, "tq", h.expectDeclareOK())
}

// rabbit_binary_generator.erl amqp_exception_explanation/2 formats
// "~ts - ~ts" with chars_limit 255: 255 characters pass whole, longer texts
// keep 252 characters and end with "...".
func TestRMQReplyTextCharsLimit(t *testing.T) {
	const name = "INTERNAL_ERROR"
	fit := strings.Repeat("é", 255-len(name)-3)
	require.Equal(t, name+" - "+fit, RMQReplyText(name, fit), "255 characters are not cut")
	over := fit + "x"
	got := RMQReplyText(name, over)
	require.Equal(t, 255, utf8.RuneCountInString(got), "cut to 255 characters")
	require.Equal(t, (name + " - " + over)[:len(name+" - ")+2*(252-len(name+" - "))]+"...", got)
}
