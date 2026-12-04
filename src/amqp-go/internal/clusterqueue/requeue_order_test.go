package clusterqueue

import (
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// readyIDs is the queue's ready message IDs, head first.
func readyIDs(m *Machine) []MessageID {
	var ids []MessageID
	for _, message := range m.state.Queues[queueName].Ready {
		ids = append(ids, message.ID)
	}
	return ids
}

func idRange(from, to MessageID) []MessageID {
	var ids []MessageID
	for id := from; id <= to; id++ {
		ids = append(ids, id)
	}
	return ids
}

// A requeued message goes back to its place in publish order, as in a
// RabbitMQ classic queue (rabbit_variable_queue.erl requeue/2). Live, pf8-rmq
// (rabbitmq:4.4.0), 200 messages: prefetch 50, receive 10, cancel, close: a
// new consumer gets 0..199 in order; basic.get 0..4, reject 3 then 1 with the
// rest held: the queue reads 1, 3, 5, 6, ...
func TestRequeueRestoresPublishOrder(t *testing.T) {
	t.Run("cancel_then_close", func(t *testing.T) {
		m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 50})
		for range 200 {
			require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("m")}).Err())
		}
		for seq := uint64(1); seq <= 50; seq++ {
			require.NoError(t, apply(t, m, QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Sequence: seq}).Err())
		}
		var kept []AttemptID
		for attempt := AttemptID(1); attempt <= 10; attempt++ {
			kept = append(kept, attempt)
		}
		require.NoError(t, apply(t, m, stopCommand(id, 1, "c1", 51, kept...)).Err())
		require.Equal(t, idRange(11, 200), readyIDs(m), "the flights the channel never received are back where they were")
		require.NoError(t, apply(t, m, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1"}).Err())
		require.Equal(t, idRange(1, 200), readyIDs(m), "the close puts the channel's deliveries back at the head, in order")
	})
	t.Run("reject_out_of_order", func(t *testing.T) {
		m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 5})
		for range 200 {
			require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("m")}).Err())
		}
		for seq := uint64(1); seq <= 5; seq++ {
			require.NoError(t, apply(t, m, QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Sequence: seq}).Err())
		}
		requeue := QueueCommand{Kind: RequeueMessage, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Sequence: 6, Attempt: 4}
		require.NoError(t, apply(t, m, requeue).Err())
		requeue.Sequence, requeue.Attempt = 7, 2
		require.NoError(t, apply(t, m, requeue).Err())
		require.Equal(t, append([]MessageID{2, 4}, idRange(6, 200)...), readyIDs(m))
		q := m.state.Queues[queueName]
		require.True(t, q.Ready[0].Redelivered && q.Ready[1].Redelivered && !q.Ready[2].Redelivered)
		require.NoError(t, apply(t, m, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1"}).Err())
		require.Equal(t, idRange(1, 200), readyIDs(m))
	})
}

// insertReady's free-slot hint never changes what Ready holds: a random mix
// of publishes, head pops and requeues keeps Ready equal to the sorted model
// and readyBytes equal to its sum, across the array moves the hint survives.
func TestInsertReadyMatchesSortedModel(t *testing.T) { insertReadyMatchesSortedModel(t, 0, 10) }

// TestInsertReadyMatchesSortedModelMoreSeeds is TestInsertReadyMatchesSortedModel over seeds 10-19.
func TestInsertReadyMatchesSortedModelMoreSeeds(t *testing.T) {
	insertReadyMatchesSortedModel(t, 10, 20)
}

func insertReadyMatchesSortedModel(t *testing.T, from, to uint64) {
	for seed := from; seed < to; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 7))
			q := &queueState{}
			var model []MessageID
			var held []messageState
			next := MessageID(0)
			for step := range 4000 {
				switch op := rng.IntN(10); {
				case op < 4:
					next++
					q.pushReady(messageState{ID: next, Body: make([]byte, 1+rng.IntN(9))})
					model = append(model, next)
				case op < 7 && len(q.Ready) != 0:
					held = append(held, q.popReadyHead())
					model = model[1:]
				case len(held) != 0:
					i := rng.IntN(len(held))
					q.requeue(held[i])
					at, _ := slices.BinarySearch(model, held[i].ID)
					model = slices.Insert(model, at, held[i].ID)
					held = slices.Delete(held, i, i+1)
				}
				// The whole order and byte count, every step; by index, as a copy of each message
				// is most of the cost under -race.
				same := len(q.Ready) == len(model)
				var bytes uint64
				for i := range q.Ready {
					message := &q.Ready[i]
					same = same && message.ID == model[i]
					bytes += uint64(message.logicalBodySize())
				}
				if !same {
					got := make([]MessageID, 0, len(q.Ready))
					for i := range q.Ready {
						got = append(got, q.Ready[i].ID)
					}
					require.Equal(t, model, got, "step %d", step)
				}
				require.Equal(t, bytes, q.readyBytes, "step %d", step)
				if q.readyBuf != nil {
					require.NotEmpty(t, q.Ready, "step %d: an empty queue keeps no array", step)
					require.Less(t, q.readyFront, len(q.readyBuf), "step %d", step)
					require.Same(t, &q.readyBuf[q.readyFront], &q.Ready[0], "step %d: the hint never keeps a dead array alive", step)
				}
			}
		})
	}
}

// The free-slot hint follows Ready across the array moves a requeue makes,
// and a Ready that some other writer replaced is left alone.
func TestInsertReadyHintSurvivesArrayMoves(t *testing.T) {
	fresh := func(ids ...MessageID) *queueState {
		q := &queueState{}
		for _, id := range ids {
			q.pushReady(messageState{ID: id})
		}
		return q
	}
	order := func(q *queueState) []MessageID {
		var ids []MessageID
		for _, message := range q.Ready {
			ids = append(ids, message.ID)
		}
		return ids
	}

	t.Run("tail_side_insert_that_grows", func(t *testing.T) {
		q := fresh(1, 2, 3, 4, 5, 6, 7, 9)
		q.popReadyHead()
		q.requeue(messageState{ID: 1})
		require.NotNil(t, q.readyBuf, "the head requeue moved Ready into an array with room in front")
		q.Ready = q.Ready[:len(q.Ready):len(q.Ready)] // full, so the next insert grows the array
		q.requeue(messageState{ID: 8})
		require.Equal(t, []MessageID{1, 2, 3, 4, 5, 6, 7, 8, 9}, order(q))
		require.Nil(t, q.readyBuf, "the array the tail-side insert left behind is not kept")
	})
	t.Run("ready_replaced_behind_the_hint", func(t *testing.T) {
		q := fresh(10, 11, 12, 13)
		q.popReadyHead()
		q.requeue(messageState{ID: 10})
		old, oldFront := q.readyBuf, q.readyFront
		q.Ready = slices.Clone(q.Ready) // as a writer that does not know the hint would
		q.requeue(messageState{ID: 5})
		require.Equal(t, []MessageID{5, 10, 11, 12, 13}, order(q))
		require.NotZero(t, oldFront)
		for _, message := range old[:oldFront] {
			require.Zero(t, message.ID, "the replaced array's free slots are not written")
		}
	})
}

// A message the client never received goes back to its place without the
// redelivered flag: a returned claim (its body could not be read), and the
// flights a cancel hands back because they never reached the channel.
func TestReturnedMessagesAreNotRedelivered(t *testing.T) {
	m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 4})
	for range 6 {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("m")}).Err())
	}
	for seq := uint64(1); seq <= 4; seq++ {
		require.NoError(t, apply(t, m, QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Sequence: seq}).Err())
	}
	ret := QueueCommand{Kind: ReturnMessage, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Sequence: 5, Attempt: 2}
	require.NoError(t, apply(t, m, ret).Err())
	require.Equal(t, []MessageID{2, 5, 6}, readyIDs(m), "the returned claim is back in its place")
	require.False(t, m.state.Queues[queueName].Ready[0].Redelivered, "no client saw it")
	require.ErrorIs(t, apply(t, m, func() QueueCommand { c := ret; c.Sequence = 6; return c }()).Err(), ErrUnknownAttempt)

	require.NoError(t, apply(t, m, stopCommand(id, 1, "c1", 7, 1)).Err())
	require.Equal(t, []MessageID{2, 3, 4, 5, 6}, readyIDs(m))
	for _, message := range m.state.Queues[queueName].Ready {
		require.False(t, message.Redelivered, "message %d never reached the channel", message.ID)
	}
	require.NoError(t, apply(t, m, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1",
		Attempt: 4}).Err())
	require.Equal(t, idRange(1, 6), readyIDs(m))
	require.True(t, m.state.Queues[queueName].Ready[0].Redelivered, "the kept delivery reached the channel")
}

// A release names the newest attempt its gateway handed to the client. The
// flights past it never reached the client: they go back in place without
// the redelivered flag, exactly as a cancel returns the flights its channel
// never received. The flights at or before it come back redelivered, and a
// release whose gateway is gone (a lease expiry) flags every flight.
func TestReleaseFlagsOnlyWhatTheClientReceived(t *testing.T) {
	setup := func(t *testing.T) (*Machine, QueueID) {
		m, id := stopFixture(t, QueueSpec{}, QueueCommand{Prefetch: 4})
		for range 6 {
			require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("m")}).Err())
		}
		for seq := uint64(1); seq <= 4; seq++ {
			require.NoError(t, apply(t, m, QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Sequence: seq}).Err())
		}
		return m, id
	}
	flags := func(m *Machine) []bool {
		var out []bool
		for _, message := range m.state.Queues[queueName].Ready {
			out = append(out, message.Redelivered)
		}
		return out
	}
	release := func(id QueueID, delivered AttemptID) QueueCommand {
		return QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: id, Session: 1, Owner: "c1", Attempt: delivered}
	}

	m, id := setup(t)
	restored := &Machine{}
	require.NoError(t, restored.Restore(mustSnapshot(t, m)))
	require.NoError(t, apply(t, m, release(id, 2)).Err())
	require.Equal(t, idRange(1, 6), readyIDs(m), "in place, in order")
	require.Equal(t, []bool{true, true, false, false, false, false}, flags(m), "attempts 3 and 4 never reached the client")
	after := mustSnapshot(t, m)
	require.NoError(t, apply(t, m, release(id, 2)).Err())
	require.Equal(t, after, mustSnapshot(t, m), "a retried release changes nothing")
	require.NoError(t, apply(t, restored, release(id, 2)).Err())
	require.Equal(t, after, mustSnapshot(t, restored), "a restored replica applies the release the same way")

	stopped, id := setup(t)
	require.NoError(t, apply(t, stopped, stopCommand(id, 1, "c1", 5, 1, 2)).Err())
	require.NoError(t, apply(t, stopped, release(id, 2)).Err())
	require.Equal(t, flags(m), flags(stopped), "a release returns what a cancel then close returns")

	none, id := setup(t)
	require.NoError(t, apply(t, none, release(id, 0)).Err())
	require.Equal(t, []bool{false, false, false, false, false, false}, flags(none), "nothing was handed over")

	expired, _ := setup(t)
	require.EqualValues(t, 1, apply(t, expired, QueueCommand{Kind: ExpireSessions, Deadline: 1 << 62}).Count)
	require.Equal(t, []bool{true, true, true, true, false, false}, flags(expired), "an expired session's flights may all have been seen")
}

// The release's delivered cursor rides in Attempt.
func TestReleaseQueueSessionCodec(t *testing.T) {
	command := QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: 7, Session: 2, Owner: "o", Attempt: 9, NowUnixNS: 5}
	wire, err := EncodeCommand(command)
	require.NoError(t, err)
	require.Equal(t, byte(7), wire[1], "kind 7")
	require.Equal(t, releaseCursorGolden, hex.EncodeToString(wire), "the encoding is stable")
	decoded, err := DecodeCommand(wire)
	require.NoError(t, err)
	require.Equal(t, AttemptID(9), decoded.Attempt)
}

// releaseCursorGolden is kind 7 for queue "/integration", incarnation 7,
// session 2, owner "o", delivered cursor 9, now 5.
const releaseCursorGolden = "050700000000200000000086a171ac2f696e746567726174696f6ea16907a17302a16fa16fa16109a15705"
