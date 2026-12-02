package clusterqueue

import (
	"encoding/hex"
	"maps"
	"slices"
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
	return QueueCommand{Kind: StopConsuming, Queue: queueName, Incarnation: id, Session: session, Owner: owner, Sequence: seq,
		Body: StopConsumingBody(0, "", kept)}
}

// foldCommand is a stop whose kept flights move into session target.
func foldCommand(id QueueID, session SessionID, owner string, seq uint64, target SessionID, targetOwner string, kept ...AttemptID) QueueCommand {
	c := stopCommand(id, session, owner, seq)
	c.Body = StopConsumingBody(target, targetOwner, kept)
	return c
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

// A second cancel on the same channel folds its kept flights into the
// channel's first stopped session of the queue, so consume/cancel loops hold
// one settlement session per queue. The flights keep their attempts, settle
// through the target, and its close releases them.
func TestStopConsumingFoldsIntoAStoppedSession(t *testing.T) {
	m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 2})
	for range 5 {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("m")}).Err())
	}
	claim := func(session SessionID, owner string, seq uint64) {
		t.Helper()
		require.NoError(t, apply(t, m, QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: id, Session: session, Owner: owner, Sequence: seq}).Err())
	}
	claim(1, "c1", 1)
	claim(1, "c1", 2)
	require.NoError(t, apply(t, m, stopCommand(id, 1, "c1", 3, 1, 2)).Err())
	open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: id, Session: 2, Owner: "c2", Prefetch: 2, Consumer: true, Deadline: 1 << 62}
	require.NoError(t, apply(t, m, open).Err())
	claim(2, "c2", 1)
	claim(2, "c2", 2)

	// A fold into anything but a stopped session of the queue with its owner
	// is refused and changes nothing; each refusal uses up a fresh consumer.
	other := open
	other.Session, other.Owner = 3, "c3"
	require.NoError(t, apply(t, m, other).Err())
	for _, bad := range []struct {
		name   string
		target SessionID
		owner  string
	}{{"consumer target", 3, "c3"}, {"target owner", 1, "c9"}, {"missing target", 9, "c9"}} {
		before := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue
		require.ErrorIs(t, apply(t, m, foldCommand(id, open.Session, "c2", 3, bad.target, bad.owner, 3)).Err(), ErrInvalidCommand, bad.name)
		after := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue
		require.Equal(t, before, after, "%s changes nothing", bad.name)
		require.NoError(t, apply(t, m, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: id, Session: open.Session, Owner: "c2"}).Err())
		open.Session = m.state.Queues[queueName].LastSession + 1
		require.NoError(t, apply(t, m, open).Err())
		claim(open.Session, "c2", 1)
		claim(open.Session, "c2", 2)
	}
	require.NoError(t, apply(t, m, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: id, Session: 3, Owner: "c3"}).Err())
	source := open.Session
	attempts := slices.Sorted(maps.Keys(m.state.Queues[queueName].Sessions[source].Flights))
	require.Len(t, attempts, 2)

	require.NoError(t, apply(t, m, foldCommand(id, source, "c2", 3, 1, "c1", attempts[0])).Err())
	q := m.state.Queues[queueName]
	info := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue
	require.EqualValues(t, 2, info.Ready, "the flight the channel never received is back in the queue")
	require.EqualValues(t, 3, info.Unacknowledged, "the fold keeps the channel's delivery")
	require.Zero(t, info.Consumers)
	require.Empty(t, q.Sessions[source].Flights, "the stopping session is left empty for its gateway to release")
	require.Len(t, q.Sessions[1].Flights, 3, "the target holds both cancels' deliveries")
	require.EqualValues(t, 3, q.Sessions[1].Prefetch, "the target's prefetch covers what it holds")
	before := mustSnapshot(t, m)
	require.NoError(t, apply(t, m, foldCommand(id, source, "c2", 3, 1, "c1", attempts[0])).Err())
	require.Equal(t, before, mustSnapshot(t, m), "a retried fold changes nothing")

	restored := &Machine{}
	require.NoError(t, restored.Restore(mustSnapshot(t, m)))
	require.Equal(t, mustSnapshot(t, m), mustSnapshot(t, restored), "a folded session survives a snapshot")
	ack := QueueCommand{Kind: AckMessage, Queue: queueName, Incarnation: id, Session: source, Owner: "c2", Sequence: 4, Attempt: attempts[0]}
	require.ErrorIs(t, apply(t, restored, ack).Err(), ErrUnknownAttempt, "the folded delivery is no longer the stopping session's")
	ack.Session, ack.Owner, ack.Sequence = 1, "c1", 4
	require.NoError(t, apply(t, restored, ack).Err(), "the folded delivery settles through the target")
	require.NoError(t, apply(t, restored, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: id, Session: source, Owner: "c2"}).Err())
	require.EqualValues(t, 2, apply(t, restored, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue.Ready,
		"releasing the empty stopped session requeues nothing")
	require.NoError(t, apply(t, restored, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1"}).Err())
	info = apply(t, restored, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue
	require.EqualValues(t, 4, info.Ready, "the target's release requeues what both cancels kept")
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
	require.Equal(t, command.Body, decoded.Body)
	require.Equal(t, command.Session, decoded.Session)

	// A consumer's whole credit fits: the kept list rides in the body, not in
	// Attempts, whose decode limit is a settlement batch.
	var all []AttemptID
	for i := range MaxConsumerCredit {
		all = append(all, AttemptID(i+1))
	}
	for name, good := range map[string]QueueCommand{
		"whole credit": stopCommand(7, 2, "o", 4, all...),
		"fold":         foldCommand(7, 2, "o", 4, 1, "t", 3, 9),
	} {
		wire, err := EncodeCommand(good)
		require.NoError(t, err, name)
		decoded, err := DecodeCommand(wire)
		require.NoError(t, err, name)
		require.Equal(t, good.Body, decoded.Body, name)
	}

	for name, bad := range map[string]QueueCommand{
		"unsorted":        stopCommand(7, 2, "o", 1, 9, 3),
		"duplicate":       stopCommand(7, 2, "o", 1, 3, 3),
		"zero":            stopCommand(7, 2, "o", 1, 0),
		"no session":      stopCommand(7, 0, "o", 1),
		"no owner":        stopCommand(7, 2, "", 1),
		"no queue":        {Kind: StopConsuming, Incarnation: 7, Session: 2, Owner: "o", Sequence: 1, Body: StopConsumingBody(0, "", nil)},
		"incarnation":     stopCommand(0, 2, "o", 1),
		"no sequence":     stopCommand(7, 2, "o", 0),
		"no body":         func() QueueCommand { c := stopCommand(7, 2, "o", 1); c.Body = nil; return c }(),
		"short body":      func() QueueCommand { c := stopCommand(7, 2, "o", 1, 3); c.Body = c.Body[:len(c.Body)-1]; return c }(),
		"attempts":        func() QueueCommand { c := stopCommand(7, 2, "o", 1); c.Attempts = []AttemptID{1}; return c }(),
		"attempt":         func() QueueCommand { c := stopCommand(7, 2, "o", 1); c.Attempt = 1; return c }(),
		"fold self":       foldCommand(7, 2, "o", 1, 2, "o"),
		"no target":       foldCommand(7, 2, "o", 1, 0, "t"),
		"no target owner": foldCommand(7, 2, "o", 1, 1, ""),
		"too many":        stopCommand(7, 2, "o", 1, append(all, MaxConsumerCredit+1)...),
	} {
		wire, err := EncodeCommand(bad)
		if err == nil {
			_, err = DecodeCommand(wire)
		}
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
}

// stopConsumingGolden is kind 30 for queue "/integration", incarnation 7, session 2, owner "o", sequence 4, keeping attempts 3 and 9 in the
// stopping session (no target).
const stopConsumingGolden = "051e000000001d0000001985a171ac2f696e746567726174696f6ea16907a17302a16fa16fa16e0400000000000000000000000000000000030000000000000009"
