package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// RabbitMQ 4.x parity for channel-level methods. Each test cites the RabbitMQ
// source (rabbitmq-server main, deps/rabbit/src) or the rabbitmq.com page that
// defines the behaviour it asserts.

func (h *frameHarness) sendMethod(class, method uint16, m interface{ Serialize() ([]byte, error) }) {
	h.t.Helper()
	payload, err := m.Serialize()
	require.NoError(h.t, err)
	h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, class, method, payload))
}

func (h *frameHarness) publishWithHeader(exchange, key string, header *protocol.ContentHeader, body string) {
	h.t.Helper()
	h.sendMethod(60, protocol.BasicPublish, &protocol.BasicPublishMethod{Exchange: exchange, RoutingKey: key})
	header.ClassID = 60
	header.BodySize = uint64(len(body))
	payload, err := header.Serialize()
	require.NoError(h.t, err)
	h.push(&protocol.Frame{Type: protocol.FrameHeader, Channel: h.ch.ID, Size: uint32(len(payload)), Payload: payload})
	h.push(&protocol.Frame{Type: protocol.FrameBody, Channel: h.ch.ID, Size: uint32(len(body)), Payload: []byte(body)})
}

func (h *frameHarness) useDeclaredQueue(queue string) {
	h.ch.Mutex.Lock()
	h.ch.CurrentQueue = queue
	h.ch.Mutex.Unlock()
}

// basic.consume with no-wait set gets no basic.consume-ok.
// RabbitMQ: rabbit_channel.erl basic_consume/8 replies through
// ok_msg(NoWait, #'basic.consume_ok'{}), which is undefined when NoWait is true.
// AMQP 0-9-1 spec, basic.consume no-wait: "the server will not respond to the method".
func TestRMQParity_ConsumeNoWaitSendsNoConsumeOk(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.declare("jobs", nil)
	h.start()
	h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: "jobs", ConsumerTag: "quiet", NoWait: true})
	h.qos(5)
	h.expectQosOK(wireFrameDeadline)
	h.publish("jobs", "m")
	_, body, _ := h.delivery()
	require.Equal(t, "m", body, "the no-wait consumer is registered and delivering")
}

// queue.bind with no-wait set gets no queue.bind-ok.
// RabbitMQ: rabbit_channel.erl handle_method(#'queue.bind'{nowait = NoWait}) ends in
// return_ok(State, NoWait, #'queue.bind_ok'{}).
func TestRMQParity_QueueBindNoWaitSendsNoBindOk(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.declare("jobs", nil)
	h.start()
	h.sendMethod(50, protocol.QueueBind, &protocol.QueueBindMethod{Queue: "jobs", Exchange: "amq.direct", RoutingKey: "k", NoWait: true})
	h.qos(5)
	h.expectQosOK(wireFrameDeadline)
	require.NoError(t, h.b.PublishMessage("amq.direct", "k", &protocol.Message{Body: []byte("m")}))
	ready, _ := h.counts("jobs")
	require.EqualValues(t, 1, ready, "the no-wait binding routes")
}

// basic.consume with an empty queue name consumes from the channel's most
// recently declared queue, and fails 404 when there is none.
// RabbitMQ: rabbit_channel.erl expand_shortcuts(#'basic.consume'{}) applies
// expand_queue_name_shortcut, which raises not_found "no previously declared queue".
func TestRMQParity_ConsumeEmptyQueueUsesLastDeclared(t *testing.T) {
	t.Run("declared", func(t *testing.T) {
		h := newFrameHarness(t, newPushRuntime(t, true), 10)
		h.declare("jobs", nil)
		h.publish("jobs", "m")
		h.useDeclaredQueue("jobs")
		h.start()
		h.consume("", "c")
		_, body, _ := h.delivery()
		require.Equal(t, "m", body)
	})
	t.Run("none_declared", func(t *testing.T) {
		h := newFrameHarness(t, newPushRuntime(t, true), 10)
		h.start()
		h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{ConsumerTag: "c"})
		h.expectChannelClose(404, "no previously declared queue", 60, protocol.BasicConsume)
	})
}

// queue.bind and queue.unbind with an empty queue AND an empty routing key use the
// most recently declared queue's name as the routing key too.
// RabbitMQ: rabbit_channel.erl expand_shortcuts(#'queue.bind'{}) and
// (#'queue.unbind'{}) apply expand_routing_key_shortcut(<<>>, <<>>, State) -> MRDQ.
func TestRMQParity_BindEmptyQueueAndKeyUsesLastDeclared(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.declare("jobs", nil)
	h.useDeclaredQueue("jobs")
	h.start()
	h.sendMethod(50, protocol.QueueBind, &protocol.QueueBindMethod{Exchange: "amq.direct"})
	class, method, _ := nextMethodFrame(t, h.out)
	require.Equal(t, [2]uint16{50, 21}, [2]uint16{class, method}, "queue.bind-ok")
	require.NoError(t, h.b.PublishMessage("amq.direct", "jobs", &protocol.Message{Body: []byte("routed")}))
	ready, _ := h.counts("jobs")
	require.EqualValues(t, 1, ready, "the binding key is the queue name")

	h.sendMethod(50, protocol.QueueUnbind, &protocol.QueueUnbindMethod{Exchange: "amq.direct"})
	class, method, _ = nextMethodFrame(t, h.out)
	require.Equal(t, [2]uint16{50, 51}, [2]uint16{class, method}, "queue.unbind-ok")
	require.NoError(t, h.b.PublishMessage("amq.direct", "jobs", &protocol.Message{Body: []byte("dropped")}))
	ready, _ = h.counts("jobs")
	require.EqualValues(t, 1, ready, "the unbind removed the queue-name binding")
}

// The routing key shortcut needs an empty queue AND an empty key: an explicit
// queue keeps an empty key, and an empty queue keeps an explicit key.
// RabbitMQ: rabbit_channel.erl expand_routing_key_shortcut/3 rewrites the key
// only for (<<>>, <<>>); expand_queue_name_shortcut/2 rewrites the queue alone.
func TestRMQParity_BindShortcutIsOneSidedWhenOneSideIsGiven(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.declare("jobs", nil)
	h.useDeclaredQueue("jobs")
	h.start()
	expect := func(method uint16, label string) {
		t.Helper()
		class, got, _ := nextMethodFrame(t, h.out)
		require.Equal(t, [2]uint16{50, method}, [2]uint16{class, got}, label)
	}
	depth := func(want int, label string) {
		t.Helper()
		ready, _ := h.counts("jobs")
		require.EqualValues(t, want, ready, label)
	}
	publish := func(key string) {
		t.Helper()
		if err := h.b.PublishMessage("amq.direct", key, &protocol.Message{Body: []byte(key)}); err != nil {
			require.ErrorIs(t, err, broker.ErrNoRoute)
		}
	}

	h.sendMethod(50, protocol.QueueBind, &protocol.QueueBindMethod{Queue: "jobs", Exchange: "amq.direct"})
	expect(21, "queue.bind-ok, explicit queue and empty key")
	publish("jobs")
	depth(0, "an explicit queue keeps the empty key: no binding under the queue name")
	publish("")
	depth(1, "the binding key is empty")
	h.sendMethod(50, protocol.QueueUnbind, &protocol.QueueUnbindMethod{Queue: "jobs", Exchange: "amq.direct"})
	expect(51, "queue.unbind-ok, explicit queue and empty key")
	publish("")
	depth(1, "the unbind removed the empty-key binding")

	h.sendMethod(50, protocol.QueueBind, &protocol.QueueBindMethod{Exchange: "amq.direct", RoutingKey: "k"})
	expect(21, "queue.bind-ok, empty queue and explicit key")
	publish("jobs")
	depth(1, "an empty queue keeps the explicit key: no binding under the queue name")
	publish("k")
	depth(2, "the last declared queue is bound with key k")
	h.sendMethod(50, protocol.QueueUnbind, &protocol.QueueUnbindMethod{Exchange: "amq.direct", RoutingKey: "k"})
	expect(51, "queue.unbind-ok, empty queue and explicit key")
	publish("k")
	depth(2, "the unbind removed the k binding of the last declared queue")
}

// A malformed expiration property closes the channel with 406, with RabbitMQ's
// reply text. RabbitMQ: rabbit_channel.erl check_expiration_header/1 raises
// precondition_failed "invalid expiration '~ts': ~tp" when
// rabbit_basic:parse_expiration/1 fails (string:to_integer/1 with no leftover,
// then rabbit_misc:check_expiry/1: 0 to 315_360_000_000). A present-but-empty
// property is no_integer. Texts captured from rabbitmq:4.4.0.
func TestRMQParity_InvalidExpirationClosesChannel406(t *testing.T) {
	for value, reason := range map[string]string{
		"not-a-number":         "no_integer",
		"":                     "no_integer",
		"-1":                   "{value_negative,-1}",
		"-0005":                "{value_negative,-5}",
		"1.5":                  `{leftover_string,".5"}`,
		"1 ":                   `{leftover_string," "}`,
		"5\x01":                "{leftover_string,[1]}",
		"315360000001":         "{value_too_large,315360000001}",
		"99999999999999999999": "{value_too_large,\n" + strings.Repeat(" ", 44) + "99999999999999999999}",
	} {
		t.Run("invalid_"+value, func(t *testing.T) {
			h := newFrameHarness(t, newPushRuntime(t, true), 10)
			h.declare("jobs", nil)
			h.start()
			h.publishWithHeader("", "jobs", &protocol.ContentHeader{PropertyFlags: protocol.FlagExpiration, Expiration: value}, "m")
			h.qos(5)
			h.expectChannelClose(406, "PRECONDITION_FAILED - invalid expiration '"+value+"': "+reason, 60, protocol.BasicPublish)
			ready, _ := h.counts("jobs")
			require.Zero(t, ready, "the refused message is not stored")
		})
	}
	for _, value := range []string{"0", "007", "+5", "315360000000"} {
		t.Run("valid_"+value, func(t *testing.T) {
			h := newFrameHarness(t, newPushRuntime(t, true), 10)
			h.declare("jobs", nil)
			h.start()
			h.publishWithHeader("", "jobs", &protocol.ContentHeader{PropertyFlags: protocol.FlagExpiration, Expiration: value}, "m")
			h.qos(5)
			h.expectQosOK(wireFrameDeadline)
		})
	}
}

// Reply texts at the shortstr limit, captured from rabbitmq:4.4.0 (pf3
// A50-A55). io_lib_format continues the pretty-printed reason from the column
// the text reached on its line, so after a newline or a tab the indent is 74
// or 88; chars_limit 255 then cuts the text to 252 characters and "...". A
// text still over 255 bytes (multibyte characters) cannot be encoded: RabbitMQ
// fails the connection with a bare 541 INTERNAL_ERROR, class/method 0.
func TestRMQParity_ExpirationReplyTextAtTheShortstrLimit(t *testing.T) {
	publish := func(t *testing.T, expiration string) *frameHarness {
		h := newFrameHarness(t, newPushRuntime(t, true), 10)
		h.declare("jobs", nil)
		h.start()
		h.publishWithHeader("", "jobs", &protocol.ContentHeader{PropertyFlags: protocol.FlagExpiration, Expiration: expiration}, "m")
		h.qos(5)
		return h
	}
	cut := func(text string) string { return string([]rune(text)[:252]) + "..." }
	a := strings.Repeat("a", 70)
	b := strings.Repeat("b", 60)
	for name, tc := range map[string]struct{ expiration, text string }{
		"newline": {"5\n" + a, cut("PRECONDITION_FAILED - invalid expiration '5\n" + a + "': {leftover_string,\n" +
			strings.Repeat(" ", 74) + `"\n` + a + `"}`)},
		"tab": {"5\t" + b, cut("PRECONDITION_FAILED - invalid expiration '5\t" + b + "': {leftover_string,\n" +
			strings.Repeat(" ", 88) + `"\t` + b + `"}`)},
		"255_bytes": {strings.Repeat("é", 100), "PRECONDITION_FAILED - invalid expiration '" + strings.Repeat("é", 100) + "': no_integer"},
	} {
		t.Run(name, func(t *testing.T) {
			publish(t, tc.expiration).expectChannelClose(406, tc.text, 60, protocol.BasicPublish)
		})
	}
	for name, expiration := range map[string]string{"2_byte": strings.Repeat("é", 120), "3_byte": "5" + strings.Repeat("€", 70)} {
		t.Run(name, func(t *testing.T) {
			publish(t, expiration).expectConnectionCloseText(541, "INTERNAL_ERROR", 0, 0)
		})
	}
}

// A publish is checked in RabbitMQ's order: the exchange exists (404) and is
// not internal (403), then the expiration (406), then user_id (406).
// RabbitMQ: rabbit_channel.erl handle_method basic.publish
// (lookup_or_die, check_internal_exchange/1, check_expiration_header/1, then
// check_user_id_header/2). Captured from rabbitmq:4.4.0.
func TestRMQParity_PublishCheckOrder(t *testing.T) {
	for name, tc := range map[string]struct {
		exchange string
		header   protocol.ContentHeader
		code     uint16
		text     string
	}{
		"missing_exchange_then_expiration": {"nope", protocol.ContentHeader{PropertyFlags: protocol.FlagExpiration, Expiration: "abc"},
			404, "NOT_FOUND - no exchange 'nope' in vhost '/'"},
		"missing_exchange_then_user_id": {"nope", protocol.ContentHeader{PropertyFlags: protocol.FlagUserID, UserID: "someone"},
			404, "NOT_FOUND - no exchange 'nope' in vhost '/'"},
		"internal_exchange_then_expiration": {"internal", protocol.ContentHeader{PropertyFlags: protocol.FlagExpiration, Expiration: "abc"},
			403, "ACCESS_REFUSED - cannot publish to internal exchange 'internal' in vhost '/'"},
		"expiration_then_user_id": {"", protocol.ContentHeader{PropertyFlags: protocol.FlagExpiration | protocol.FlagUserID, Expiration: "abc", UserID: "someone"},
			406, "PRECONDITION_FAILED - invalid expiration 'abc': no_integer"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newFrameHarness(t, newPushRuntime(t, true), 10)
			h.declare("jobs", nil)
			require.NoError(t, h.b.DeclareExchange("internal", "direct", true, false, true, nil))
			h.start()
			header := tc.header
			h.publishWithHeader(tc.exchange, "jobs", &header, "m")
			h.qos(5)
			h.expectChannelClose(tc.code, tc.text, 60, protocol.BasicPublish)
		})
	}
}

// Redeclaring a queue compares only the arguments the classic queue type
// defines; any other argument is not part of queue equivalence.
// RabbitMQ: rabbit_amqqueue.erl assert_args_equivalence/2 checks
// rabbit_queue_type:arguments(queue_arguments, Type), the list in
// rabbit_classic_queue.erl capabilities/0; integer widths share one type_class
// (rabbit_misc.erl type_class/1), and an absent x-queue-type equals "classic"
// (rabbit_misc.erl assert_field_equivalence/4).
func TestRMQParity_RedeclareComparesClassicArgumentsOnly(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	_, err := h.b.DeclareQueue("q", true, false, false, map[string]interface{}{"x-custom": "a", "x-message-ttl": int32(1000)})
	require.NoError(t, err)

	for name, args := range map[string]map[string]interface{}{
		"other_value":         {"x-custom": "b", "x-message-ttl": int32(1000)},
		"other_absent":        {"x-message-ttl": int64(1000)},
		"classic_type_absent": {"x-custom": "a", "x-message-ttl": int32(1000), "x-queue-type": "classic"},
	} {
		_, err := h.b.DeclareQueue("q", true, false, false, args)
		require.NoError(t, err, name)
	}
	for key, args := range map[string]map[string]interface{}{
		"x-message-ttl":  {"x-custom": "a", "x-message-ttl": int32(2000)},
		"x-max-priority": {"x-custom": "a", "x-message-ttl": int32(1000), "x-max-priority": int32(5)},
		"x-queue-type":   {"x-custom": "a", "x-message-ttl": int32(1000), "x-queue-type": "quorum"},
	} {
		_, err := h.b.DeclareQueue("q", true, false, false, args)
		require.ErrorIs(t, err, broker.ErrInequivalentArgs, key)
		require.ErrorContains(t, err, "inequivalent arg '"+key+"'")
	}
}

// A consume that conflicts with an exclusive consumer is 403 "in exclusive use",
// in both orders. 405 stays reserved for exclusive QUEUES held by another connection.
// RabbitMQ: rabbit_amqqueue_process.erl basic_consume returns
// exclusive_consume_unavailable, which rabbit_classic_queue.erl consume/3 maps to
// {error, access_refused, "~ts in exclusive use"}.
func TestRMQParity_ExclusiveConsumerConflictIs403(t *testing.T) {
	for name, order := range map[string][2]bool{
		"exclusive_then_shared": {true, false},
		"shared_then_exclusive": {false, true},
	} {
		t.Run(name, func(t *testing.T) {
			h := newFrameHarness(t, newPushRuntime(t, true), 10)
			h.declare("jobs", nil)
			h.start()
			h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: "jobs", ConsumerTag: "first", Exclusive: order[0]})
			class, method, _ := nextMethodFrame(t, h.out)
			require.Equal(t, [2]uint16{60, 21}, [2]uint16{class, method}, "basic.consume-ok")
			h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: "jobs", ConsumerTag: "second", Exclusive: order[1]})
			h.expectChannelClose(403, "ACCESS_REFUSED - queue 'jobs' in vhost '/' in exclusive use", 60, protocol.BasicConsume)
		})
	}
}

// A new classic queue refuses an argument that only another queue type
// defines, after it has validated its own arguments; a redeclare of an
// existing queue checks equivalence only. RabbitMQ: rabbit_amqqueue.erl
// check_declare_arguments/3 and check_arguments_key/4 (run by declare/7 only
// for a queue rabbit_channel.erl queue.declare did not find). Captured from
// rabbitmq:4.4.0: "PRECONDITION_FAILED - invalid arg 'x-dead-letter-strategy'
// for queue 'q' in vhost '/' of queue type rabbit_classic_queue", and
// "invalid arg 'x-max-length' ..." first when x-max-length is also malformed.
func TestRMQParity_ClassicQueueRefusesOtherTypeArguments(t *testing.T) {
	b := NewClusterBroker(&deadLetterWorkerFixture{})
	refused := map[string]map[string]interface{}{
		"x-dead-letter-strategy":  {"x-dead-letter-strategy": "at-most-once"},
		"x-delivery-limit":        {"x-delivery-limit": int32(5)},
		"x-max-age":               {"x-max-age": "1D"},
		"x-consumer-timeout":      {"x-queue-type": "classic", "x-consumer-timeout": int32(5)},
		"x-initial-cluster-size":  {"x-queue-type": "", "x-initial-cluster-size": int32(3)},
		"x-stream-initial-offset": {"x-stream-initial-offset": "first"},
	}
	for key, args := range refused {
		_, err := b.DeclareQueue("q", true, false, false, args)
		require.ErrorIs(t, err, broker.ErrInvalidQueueArgument, key)
		require.EqualError(t, err, "invalid arg '"+key+"' for queue 'q' in vhost '/' of queue type rabbit_classic_queue")
	}
	_, err := b.DeclareQueue("q", true, false, false, map[string]interface{}{"x-dead-letter-strategy": "bogus"})
	require.EqualError(t, err, "invalid arg 'x-dead-letter-strategy' for queue 'q' in vhost '/' of queue type rabbit_classic_queue",
		"the key is refused before its value is checked")
	_, err = b.DeclareQueue("q", true, false, false, map[string]interface{}{"x-max-length": "abc", "x-delivery-limit": int32(5)})
	require.ErrorIs(t, err, broker.ErrInvalidQueueArgument)
	require.ErrorContains(t, err, "x-max-length", "the classic arguments are validated first")

	_, err = b.DeclareQueue("q", true, false, false, map[string]interface{}{
		"x-dead-letter-exchange": "dlx", "x-overflow": "reject-publish", "x-dead-letter-strategy": "at-least-once",
	})
	require.EqualError(t, err, "invalid arg 'x-dead-letter-strategy' for queue 'q' in vhost '/' of queue type rabbit_classic_queue",
		"at-least-once is refused on a classic queue too")

	for _, args := range []map[string]interface{}{
		{"x-queue-type": "quorum", "x-dead-letter-strategy": "at-most-once", "x-delivery-limit": int32(5)},
		{"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once"},
		{"x-queue-type": "quorum", "x-dead-letter-exchange": "dlx", "x-dead-letter-strategy": "at-least-once"},
	} {
		_, err := b.DeclareQueue("typed", true, false, false, args)
		require.NoError(t, err, "%v", args)
		_, err = b.DeleteQueue("typed", false, false)
		require.NoError(t, err)
	}

	_, err = b.DeclareQueue("q", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("q", true, false, false, map[string]interface{}{"x-delivery-limit": int32(5)})
	require.NoError(t, err, "a redeclare of an existing classic queue checks equivalence only")
}

// A quorum queue's redeclare compares the quorum queue arguments, so a
// different x-dead-letter-strategy is 406, never a silent keep. Captured from
// rabbitmq:4.4.0: "inequivalent arg 'x-dead-letter-strategy' for queue 'q' in
// vhost '/': received 'at-most-once' but current is 'at-least-once'", and with
// the argument absent "received none but current is the value 'at-least-once'
// of type 'longstr'". RabbitMQ: rabbit_amqqueue.erl assert_args_equivalence/2,
// rabbit_quorum_queue.erl capabilities/0, rabbit_misc.erl val/1.
func TestRMQParity_QuorumRedeclareComparesQuorumArguments(t *testing.T) {
	b := NewClusterBroker(&deadLetterWorkerFixture{})
	args := func(strategy string) map[string]interface{} {
		a := map[string]interface{}{"x-queue-type": "quorum", "x-dead-letter-exchange": "dlx", "x-overflow": "reject-publish"}
		if strategy != "" {
			a["x-dead-letter-strategy"] = strategy
		}
		return a
	}
	_, err := b.DeclareQueue("q", true, false, false, args("at-least-once"))
	require.NoError(t, err)
	_, err = b.DeclareQueue("q", true, false, false, args("at-least-once"))
	require.NoError(t, err, "an identical redeclare")

	_, err = b.DeclareQueue("q", true, false, false, args("at-most-once"))
	require.ErrorIs(t, err, broker.ErrInequivalentArgs)
	require.EqualError(t, err, "inequivalent arg 'x-dead-letter-strategy' for queue 'q' in vhost '/': received 'at-most-once' but current is 'at-least-once'")
	_, err = b.DeclareQueue("q", true, false, false, args(""))
	require.EqualError(t, err, "inequivalent arg 'x-dead-letter-strategy' for queue 'q' in vhost '/': received none but current is the value 'at-least-once' of type 'longstr'")
	_, err = b.DeclareQueue("q", true, false, false, map[string]interface{}{
		"x-queue-type": "quorum", "x-dead-letter-exchange": "dlx", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish", "x-max-priority": int32(5),
	})
	require.NoError(t, err, "x-max-priority is not a quorum queue argument")
}

// Values compare as Erlang terms: a long string equals the same bytes, a
// timestamp equals its seconds, and a float never equals an integer. Captured
// from rabbitmq:4.4.0 (classic redeclares): longstr vs byte array of the same
// bytes ok,
// long 1000 vs timestamp 1000 ok, long 1000 vs double 1000 is "received
// '1.0e3' but current is '1000'", and bool true vs int 1 is "received '1' but
// current is 'true'".
func TestRMQParity_RedeclareComparesValuesAsErlangTerms(t *testing.T) {
	b := NewClusterBroker(&deadLetterWorkerFixture{})
	_, err := b.DeclareQueue("s", true, false, false, map[string]interface{}{"x-queue-mode": "lazy"})
	require.NoError(t, err)
	_, err = b.DeclareQueue("s", true, false, false, map[string]interface{}{"x-queue-mode": []byte("lazy")})
	require.NoError(t, err, "binary and long string")

	// x-queue-version: StrangeQ validates x-message-ttl's value on every declare,
	// where RabbitMQ validates only a new queue's, so the probe's key can't be used.
	_, err = b.DeclareQueue("t", true, false, false, map[string]interface{}{"x-queue-version": int64(1000)})
	require.NoError(t, err)
	_, err = b.DeclareQueue("t", true, false, false, map[string]interface{}{"x-queue-version": time.Unix(1000, 0)})
	require.NoError(t, err, "timestamp and integer")
	for value, want := range map[float64]string{1000: "1.0e3", 100: "100.0", 0.0001: "0.0001", 1.5: "1.5", 1e21: "1.0e21", 123456.789: "123456.789"} {
		_, err = b.DeclareQueue("t", true, false, false, map[string]interface{}{"x-queue-version": value})
		require.EqualError(t, err, "inequivalent arg 'x-queue-version' for queue 't' in vhost '/': received '"+want+"' but current is '1000'")
	}

	_, err = b.DeclareQueue("b", true, false, false, map[string]interface{}{"x-single-active-consumer": true})
	require.NoError(t, err)
	_, err = b.DeclareQueue("b", true, false, false, map[string]interface{}{"x-single-active-consumer": int32(1)})
	require.EqualError(t, err, "inequivalent arg 'x-single-active-consumer' for queue 'b' in vhost '/': received '1' but current is 'true'")
}

// The checks a queue.declare that creates a queue gets, in RabbitMQ's order,
// captured from rabbitmq:4.4.0 (pf3 A01-A34, B01-B07). x-queue-type comes
// first and is a channel error even on a transient declare (MINOR-4); then the
// type's own argument values; then the first argument only another type
// defines: in sorted order when the request has no x-queue-type (injecting the
// default leaves RabbitMQ's table sorted), in wire order when it has one. Every
// queue type refuses the others' arguments, quorum included.
func TestRMQParity_NewQueueArgumentChecks(t *testing.T) {
	b := NewClusterBroker(&deadLetterWorkerFixture{})
	refused := func(name string, durable bool, args map[string]interface{}, order []string, text string) {
		t.Helper()
		_, _, _, err := b.declareQueue(name, durable, false, false, args, order, "")
		require.ErrorIs(t, err, broker.ErrInvalidQueueArgument, name)
		require.EqualError(t, err, text, name)
		_, err = b.describe(context.Background(), name)
		require.ErrorIs(t, err, clusterqueue.ErrQueueNotFound, "%s was not created", name)
	}
	unsupported := func(name string) string {
		return "invalid arg 'x-queue-type' for queue '" + name + "' in vhost '/': \"unsupported queue type 'bogus'\""
	}
	refused("a01", false, map[string]interface{}{"x-queue-type": "bogus"}, nil, unsupported("a01"))
	refused("a02", true, map[string]interface{}{"x-queue-type": "bogus"}, nil, unsupported("a02"))
	refused("a03", true, map[string]interface{}{"x-queue-type": int32(5)}, nil,
		"invalid arg 'x-queue-type' for queue 'a03' in vhost '/': {unacceptable_type,signedint}")
	refused("a05", false, map[string]interface{}{"x-delivery-limit": int32(5), "x-queue-type": "bogus"}, nil, unsupported("a05"))
	refused("a07", true, map[string]interface{}{"x-max-length": "abc", "x-queue-type": "bogus"}, nil, unsupported("a07"))
	_, _, _, err := b.declareQueue("a06", false, false, false, map[string]interface{}{"x-queue-type": "quorum"}, nil, "")
	require.ErrorIs(t, err, broker.ErrTransientNonexclQueuesDenied, "a known type on a transient declare reaches the 541")
	_, err = b.DeclareQueue("a04", true, false, false, map[string]interface{}{"x-queue-type": ""})
	require.NoError(t, err, "an empty x-queue-type is the default")

	classic := func(key, name string) string {
		return "invalid arg '" + key + "' for queue '" + name + "' in vhost '/' of queue type rabbit_classic_queue"
	}
	refused("a20", true, map[string]interface{}{"x-max-age": "1D", "x-delivery-limit": int32(5)},
		[]string{"x-max-age", "x-delivery-limit"}, classic("x-delivery-limit", "a20"))
	refused("b07", true, map[string]interface{}{"x-max-age": "1D", "x-consumer-timeout": int32(5)},
		[]string{"x-max-age", "x-consumer-timeout"}, classic("x-consumer-timeout", "b07"))
	refused("b04", true, map[string]interface{}{"x-queue-type": "quorum", "x-queue-mode": "lazy", "x-max-priority": int32(1)},
		[]string{"x-queue-type", "x-queue-mode", "x-max-priority"},
		"invalid arg 'x-queue-mode' for queue 'b04' in vhost '/' of queue type rabbit_quorum_queue")
	refused("b05", true, map[string]interface{}{"x-queue-type": "quorum", "x-queue-mode": "lazy", "x-max-priority": int32(1)},
		[]string{"x-queue-type", "x-max-priority", "x-queue-mode"},
		"invalid arg 'x-max-priority' for queue 'b05' in vhost '/' of queue type rabbit_quorum_queue")
	// Streams are refused by type before their arguments are looked at
	// (TestStreamQueueTypeIsRefusedUntilStreamsLand).
	stream := func(name string) string {
		return "invalid arg 'x-queue-type' for queue '" + name + "' in vhost '/': \"unsupported queue type 'stream'\""
	}
	refused("a34", true, map[string]interface{}{"x-queue-type": "stream", "x-overflow": "drop-head", "x-max-priority": int32(1)},
		[]string{"x-queue-type", "x-overflow", "x-max-priority"}, stream("a34"))
	refused("a31", true, map[string]interface{}{"x-queue-type": "quorum", "x-max-priority": "abc"}, nil,
		"invalid arg 'x-max-priority' for queue 'a31' in vhost '/' of queue type rabbit_quorum_queue")
	refused("a32", true, map[string]interface{}{"x-queue-type": "stream", "x-message-ttl": int32(5)}, nil, stream("a32"))
	refused("a32b", true, map[string]interface{}{"x-queue-type": "stream", "x-message-ttl": "abc"}, nil, stream("a32b"))
}

// An unknown x-queue-type on a transient declare closes the channel with 406,
// not the connection with 541 (live pf3 A01 on rabbitmq:4.4.0).
func TestRMQParity_UnknownQueueTypeOnTransientDeclareIsChannel406(t *testing.T) {
	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.start()
	h.sendMethod(50, 10, &protocol.QueueDeclareMethod{Queue: "a01", Arguments: map[string]interface{}{"x-queue-type": "bogus"}})
	h.expectChannelClose(406, "PRECONDITION_FAILED - invalid arg 'x-queue-type' for queue 'a01' in vhost '/': \"unsupported queue type 'bogus'\"", 50, 10)
}

// A declare stores the default x-queue-type, and the redeclare of an existing
// queue checks equivalence only: no value or key checks. The x-queue-type
// texts and the redeclares are captured from rabbitmq:4.4.0 (pf3 A10-A11,
// A40-A43, Q4).
func TestRMQParity_RedeclareChecksEquivalenceOnly(t *testing.T) {
	b := NewClusterBroker(&deadLetterWorkerFixture{})
	inequivalent := func(name string, args map[string]interface{}, text string) {
		t.Helper()
		_, err := b.DeclareQueue(name, true, false, false, args)
		require.ErrorIs(t, err, broker.ErrInequivalentArgs, text)
		require.EqualError(t, err, text)
	}
	q, err := b.DeclareQueue("a10", true, false, false, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]interface{}{"x-queue-type": "classic"}, q.Arguments, "the default type is stored")
	inequivalent("a10", map[string]interface{}{"x-queue-type": "quorum"},
		"inequivalent arg 'x-queue-type' for queue 'a10' in vhost '/': received 'quorum' but current is 'classic'")
	inequivalent("a10", map[string]interface{}{"x-queue-type": "bogus"},
		"inequivalent arg 'x-queue-type' for queue 'a10' in vhost '/': received 'bogus' but current is 'classic'")
	inequivalent("a10", map[string]interface{}{"x-queue-type": ""},
		"inequivalent arg 'x-queue-type' for queue 'a10' in vhost '/': received '' but current is 'classic'")
	_, err = b.DeclareQueue("a10", true, false, false, map[string]interface{}{"x-queue-type": "classic"})
	require.NoError(t, err)

	_, err = b.DeclareQueue("a11", true, false, false, map[string]interface{}{"x-queue-type": "quorum"})
	require.NoError(t, err)
	inequivalent("a11", nil, "inequivalent arg 'x-queue-type' for queue 'a11' in vhost '/': received 'classic' but current is 'quorum'")

	// A queue stored before the default type was stored compares as classic.
	_, err = b.submitDeclare("legacy", "", 0, clusterqueue.QueueSpec{Durable: true})
	require.NoError(t, err)
	_, err = b.DeclareQueue("legacy", true, false, false, nil)
	require.NoError(t, err)
	inequivalent("legacy", map[string]interface{}{"x-queue-type": "quorum"},
		"inequivalent arg 'x-queue-type' for queue 'legacy' in vhost '/': received 'quorum' but current is 'classic'")

	_, err = b.DeclareQueue("a40", true, false, false, map[string]interface{}{"x-message-ttl": int64(1000)})
	require.NoError(t, err)
	_, err = b.DeclareQueue("a40", true, false, false, map[string]interface{}{"x-message-ttl": time.Unix(1000, 0).UTC()})
	require.NoError(t, err, "a timestamp equals the long of the same value; the value is not validated")
	_, err = b.DeclareQueue("a41", true, false, false, map[string]interface{}{"x-dead-letter-exchange": "dlx"})
	require.NoError(t, err)
	_, err = b.DeclareQueue("a41", true, false, false, map[string]interface{}{"x-dead-letter-exchange": []byte("dlx")})
	require.NoError(t, err, "a byte array equals the long string")
	inequivalent("a41", map[string]interface{}{"x-dead-letter-exchange": "dlx", "x-max-length": "abc"},
		"inequivalent arg 'x-max-length' for queue 'a41' in vhost '/': received the value 'abc' of type 'longstr' but current is none")
	_, err = b.DeclareQueue("a41", true, false, false, map[string]interface{}{"x-dead-letter-exchange": "dlx", "x-delivery-limit": int32(5)})
	require.NoError(t, err, "another type's argument is not an equivalence argument")
}

// The redeclare of an existing queue is fenced to the incarnation it was
// checked against (NIT-2): if the queue is deleted or replaced in between, the
// declare does not create a queue without the creation checks.
func TestDeclareRedeclareIsFencedToTheIncarnation(t *testing.T) {
	b := NewClusterBroker(&deadLetterWorkerFixture{})
	_, err := b.DeclareQueue("q", true, false, false, nil)
	require.NoError(t, err)
	info, err := b.describe(context.Background(), "q")
	require.NoError(t, err)
	_, err = b.DeleteQueue("q", false, false)
	require.NoError(t, err)
	_, err = b.submitDeclare("q", "", info.Incarnation, info.QueueSpec)
	require.ErrorIs(t, err, clusterqueue.ErrQueueNotFound, "a fenced redeclare of a deleted queue creates nothing")
	_, err = b.DeclareQueue("q", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.submitDeclare("q", "", info.Incarnation, info.QueueSpec)
	require.ErrorIs(t, err, clusterqueue.ErrQueueIncarnation, "nor redeclares the queue that replaced it")
}

// A typed queue.declare refuses the first other-type argument in wire order,
// so the handler must pass the table order through (live pf3 B04, B05:
// quorum with x-queue-mode then x-max-priority refuses x-queue-mode, the
// other order x-max-priority).
func TestRMQParity_DeclareRefusesInWireOrder(t *testing.T) {
	longstr := func(key, value string) []byte {
		b := append([]byte{byte(len(key))}, key...)
		b = append(b, 'S', 0, 0, 0, byte(len(value)))
		return append(b, value...)
	}
	signedint := func(key string, n byte) []byte {
		return append(append([]byte{byte(len(key))}, key...), 'I', 0, 0, 0, n)
	}
	for name, tc := range map[string]struct {
		entries [][]byte
		refused string
	}{
		"queue_mode_first":   {[][]byte{longstr("x-queue-type", "quorum"), longstr("x-queue-mode", "lazy"), signedint("x-max-priority", 1)}, "x-queue-mode"},
		"max_priority_first": {[][]byte{longstr("x-queue-type", "quorum"), signedint("x-max-priority", 1), longstr("x-queue-mode", "lazy")}, "x-max-priority"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newFrameHarness(t, newPushRuntime(t, true), 10)
			h.start()
			var table []byte
			for _, entry := range tc.entries {
				table = append(table, entry...)
			}
			payload := append([]byte{0, 0, 2, 'w', 'o', 2}, 0, 0, 0, byte(len(table)))
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 50, 10, append(payload, table...)))
			h.expectChannelClose(406, "PRECONDITION_FAILED - invalid arg '"+tc.refused+"' for queue 'wo' in vhost '/' of queue type rabbit_quorum_queue", 50, 10)
		})
	}
}

// StrangeQ has no streams yet, so a stream declare is refused as an unknown
// type is, rather than declaring a queue that silently behaves as a classic
// work queue (each message to one consumer, x-stream-offset ignored).
func TestStreamQueueTypeIsRefusedUntilStreamsLand(t *testing.T) {
	b := NewClusterBroker(&deadLetterWorkerFixture{})
	unsupported := func(name string) string {
		return "invalid arg 'x-queue-type' for queue '" + name + "' in vhost '/': \"unsupported queue type 'stream'\""
	}
	for name, args := range map[string]map[string]interface{}{
		"s01": {"x-queue-type": "stream"},
		"s02": {"x-queue-type": "stream", "x-max-age": "1D"},
	} {
		_, err := b.DeclareQueue(name, true, false, false, args)
		require.ErrorIs(t, err, broker.ErrInvalidQueueArgument, name)
		require.EqualError(t, err, unsupported(name), name)
		_, err = b.describe(context.Background(), name)
		require.ErrorIs(t, err, clusterqueue.ErrQueueNotFound, "%s was not created", name)
	}

	h := newFrameHarness(t, newPushRuntime(t, true), 10)
	h.start()
	h.sendMethod(50, 10, &protocol.QueueDeclareMethod{Queue: "s03", Durable: true, Arguments: map[string]interface{}{"x-queue-type": "stream"}})
	h.expectChannelClose(406, "PRECONDITION_FAILED - "+unsupported("s03"), 50, 10)
}
