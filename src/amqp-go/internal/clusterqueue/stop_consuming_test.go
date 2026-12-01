package clusterqueue

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

// stopFixture declares queueName with spec and opens session 1 as a consumer.
func stopFixture(t *testing.T, spec QueueSpec, open QueueCommand) (*Machine, QueueID) {
	t.Helper()
	m := &Machine{}
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName, QueueSpec: spec})
	require.NoError(t, declared.Err())
	id := declared.Queue.Incarnation
	open.Kind, open.Queue, open.Incarnation, open.Session, open.Owner, open.Consumer, open.Deadline =
		OpenQueueSession, queueName, id, 1, "c1", true, 1<<62
	require.NoError(t, apply(t, m, open).Err())
	return m, id
}

func stopCommand(id QueueID, session SessionID, owner string, seq uint64, kept ...AttemptID) QueueCommand {
	return QueueCommand{Kind: StopConsuming, Queue: queueName, Incarnation: id, Session: session, Owner: owner, Sequence: seq, Attempts: kept}
}

// basic.cancel in manual-ack mode: the consumer is gone, but the deliveries the
// channel holds stay unacked on it and still settle (RabbitMQ
// rabbit_queue_consumers:remove/3 removes only the consumer). The flights the
// channel never received go back to the queue at once.
func TestStopConsumingKeepsTheChannelsDeliveries(t *testing.T) {
	m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 5})
	for range 5 {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("m")}).Err())
	}
	for seq := uint64(1); seq <= 3; seq++ {
		require.NoError(t, apply(t, m, QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Sequence: seq}).Err())
	}

	require.NoError(t, apply(t, m, stopCommand(id, 1, "c1", 4, 1, 3)).Err())
	info := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue
	require.EqualValues(t, 3, info.Ready, "attempt 2 never reached the channel and is back in the queue")
	require.EqualValues(t, 2, info.Unacknowledged, "the channel's deliveries stay unacked")
	require.Zero(t, info.Consumers, "the consumer is gone")

	before := mustSnapshot(t, m)
	require.NoError(t, apply(t, m, stopCommand(id, 1, "c1", 4, 1, 3)).Err())
	require.Equal(t, before, mustSnapshot(t, m), "a retried stop changes nothing")
	require.ErrorIs(t, apply(t, m, stopCommand(id, 1, "c1", 4)).Err(), ErrSequenceConflict,
		"a different stop under the same sequence is refused")

	ack := QueueCommand{Kind: AckMessage, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Sequence: 5, Attempt: 1}
	require.NoError(t, apply(t, m, ack).Err(), "a kept delivery acks after the stop")
	ack.Sequence, ack.Attempt = 6, 2
	require.ErrorIs(t, apply(t, m, ack).Err(), ErrUnknownAttempt, "a returned flight is no longer the session's")

	restored := &Machine{}
	require.NoError(t, restored.Restore(mustSnapshot(t, m)))
	require.Equal(t, mustSnapshot(t, m), mustSnapshot(t, restored), "a stopped session survives a snapshot")
	require.NoError(t, apply(t, restored, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1"}).Err())
	info = apply(t, restored, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue
	require.EqualValues(t, 4, info.Ready, "the channel's close releases what it still holds")
	require.Zero(t, info.Unacknowledged)
}

// A registered (push) consumer stops being assigned to; its assigned flights
// that the channel never read go back to the queue.
func TestStopConsumingEndsAssignment(t *testing.T) {
	m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 3, AutoAssign: true})
	for range 2 {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("m")}).Err())
	}
	require.EqualValues(t, 2, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue.Unacknowledged,
		"the consumer has credit left, so it is still eligible for assignment")

	require.NoError(t, apply(t, m, stopCommand(id, 1, "c1", 1, 1)).Err())
	require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("m")}).Err())
	info := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue
	require.EqualValues(t, 2, info.Ready, "nothing is assigned to a stopped consumer")
	require.EqualValues(t, 1, info.Unacknowledged)
	require.Zero(t, info.Consumers)

	restored := &Machine{}
	require.NoError(t, restored.Restore(mustSnapshot(t, m)))
	require.Equal(t, mustSnapshot(t, m), mustSnapshot(t, restored))
	ack := QueueCommand{Kind: AckMessage, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Sequence: 2, Attempt: 1}
	require.NoError(t, apply(t, restored, ack).Err())
	require.Zero(t, apply(t, restored, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue.Unacknowledged)
}

// The stopped consumer no longer holds the queue: an exclusive consumer lets
// others in, and an auto-delete queue goes with its last consumer
// (rabbit_amqqueue:basic_cancel/5 deletes it when the last one cancels).
func TestStopConsumingFreesTheQueue(t *testing.T) {
	t.Run("exclusive", func(t *testing.T) {
		m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 1, Exclusive: true})
		second := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: id, Session: 2, Owner: "c2",
			Consumer: true, Prefetch: 1, Deadline: 1 << 62}
		require.ErrorIs(t, apply(t, m, second).Err(), ErrResourceLocked)
		require.NoError(t, apply(t, m, stopCommand(id, 1, "c1", 1)).Err())
		require.NoError(t, apply(t, m, second).Err(), "the stopped exclusive consumer no longer locks the queue")
	})
	t.Run("auto_delete", func(t *testing.T) {
		m, id := stopFixture(t, QueueSpec{AutoDelete: true}, QueueCommand{Prefetch: 1})
		require.NoError(t, apply(t, m, stopCommand(id, 1, "c1", 1)).Err())
		require.ErrorIs(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Err(), ErrQueueNotFound,
			"the last consumer's cancel deletes an auto-delete queue")
	})
	t.Run("not_the_owner", func(t *testing.T) {
		m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 1})
		require.ErrorIs(t, apply(t, m, stopCommand(id, 1, "c2", 1)).Err(), ErrSessionOwner)
		require.EqualValues(t, 1, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue.Consumers)
	})
	t.Run("not_a_consumer", func(t *testing.T) {
		m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 1})
		get := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: id, Session: 2, Owner: "g", Prefetch: 1, Deadline: 1 << 62}
		require.NoError(t, apply(t, m, get).Err())
		require.ErrorIs(t, apply(t, m, stopCommand(id, 2, "g", 1)).Err(), ErrInvalidCommand, "a basic.get session has no consumer to stop")
		require.EqualValues(t, 1, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue.Consumers)
		restored := &Machine{}
		require.NoError(t, restored.Restore(mustSnapshot(t, m)), "a refused stop is a valid latest result")
	})
}

// Kind 30 on the wire, and what a stop may carry.
func TestStopConsumingCodec(t *testing.T) {
	require.Equal(t, QueueCommandKind(30), StopConsuming, "the kind number is part of the log format")
	command := stopCommand(7, 2, "o", 4, 3, 9)
	wire, err := EncodeCommand(command)
	require.NoError(t, err)
	require.Equal(t, byte(frameTag), wire[0])
	require.Equal(t, byte(30), wire[1])
	require.Equal(t, stopConsumingGolden, hex.EncodeToString(wire), "the encoding is stable")
	decoded, err := DecodeCommand(wire)
	require.NoError(t, err)
	require.Equal(t, command.Attempts, decoded.Attempts)
	require.Equal(t, command.Session, decoded.Session)

	for name, bad := range map[string]QueueCommand{
		"unsorted":    stopCommand(7, 2, "o", 1, 9, 3),
		"duplicate":   stopCommand(7, 2, "o", 1, 3, 3),
		"zero":        stopCommand(7, 2, "o", 1, 0),
		"no session":  stopCommand(7, 0, "o", 1),
		"no owner":    stopCommand(7, 2, "", 1),
		"no queue":    {Kind: StopConsuming, Incarnation: 7, Session: 2, Owner: "o", Sequence: 1},
		"incarnation": stopCommand(0, 2, "o", 1),
		"no sequence": stopCommand(7, 2, "o", 0),
		"body":        func() QueueCommand { c := stopCommand(7, 2, "o", 1); c.Body = []byte("x"); return c }(),
		"attempt":     func() QueueCommand { c := stopCommand(7, 2, "o", 1); c.Attempt = 1; return c }(),
		"too many": func() QueueCommand {
			c := stopCommand(7, 2, "o", 1)
			for i := range maxRegisteredConsumerCredit + 1 {
				c.Attempts = append(c.Attempts, AttemptID(i+1))
			}
			return c
		}(),
	} {
		wire, err := EncodeCommand(bad)
		if err == nil {
			_, err = DecodeCommand(wire)
		}
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
}

// stopConsumingGolden is kind 30 for queue "/integration", incarnation 7, session 2, owner "o", sequence 4, keeping attempts 3 and 9.
const stopConsumingGolden = "051e00000000220000000086a171ac2f696e746567726174696f6ea16907a17302a16fa16fa16e04a141920309"
