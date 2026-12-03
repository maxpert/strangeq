package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A consumer session replays a settlement whose reply it lost, byte for byte,
// for as long as it lives (rabbit_fifo_client resends its pending commands).
// The replay answers the outcome the machine recorded and applies nothing: the
// rejected message is dead-lettered once, across a snapshot round trip, a lease
// renewal and later commands. Once the outcome is gone the replay gets a certain
// answer that ends the session: the session was released, the queue was
// redeclared, or eight later commands pushed it out of the ring.
func TestSessionReplayOfARejectStagesOneDeadLetter(t *testing.T) {
	for name, reject := range map[string]func(c QueueCommand, attempts []AttemptID) QueueCommand{
		"drop": func(c QueueCommand, attempts []AttemptID) QueueCommand {
			c.Kind, c.Attempt = DropMessage, attempts[0]
			return c
		},
		"settle batch": func(c QueueCommand, attempts []AttemptID) QueueCommand {
			c.Kind, c.Settlement, c.Attempts = SettleBatch, DropMessage, attempts
			return c
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := &Machine{}
			q := apply(t, m, QueueCommand{
				Kind: DeclareQueue, Queue: queueName, QueueSpec: QueueSpec{Durable: true, DeadLetter: &DeadLetterPolicy{Exchange: "dlx"}},
			})
			require.NoError(t, q.Err())
			session := QueueCommand{
				Kind: OpenQueueSession, Queue: queueName, Incarnation: q.Queue.Incarnation, Session: 1, Owner: "consumer",
				Prefetch: 2, Consumer: true, Deadline: deadLetterTestTime,
			}
			require.NoError(t, apply(t, m, session).Err())
			session.Prefetch, session.Consumer, session.Deadline = 0, false, 0
			for _, body := range []string{"a", "b", "c"} {
				require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte(body)}).Err())
			}
			var attempts []AttemptID
			for seq := uint64(1); seq <= 2; seq++ {
				claimed := runSession(t, m, session, ClaimMessage, seq)
				require.NoError(t, claimed.Err())
				attempts = append(attempts, claimed.Result.Delivery.Attempt)
			}
			command := reject(session, attempts)
			command.Sequence, command.RejectedAt = 3, deadLetterTestTime
			encoded, err := EncodeCommand(command)
			require.NoError(t, err)
			first, err := DecodeResponse(m.Apply(encoded))
			require.NoError(t, err)
			require.NoError(t, first.Err())
			staged := len(m.state.DeadLetters)
			require.NotZero(t, staged, "the reject stages its dead letters")

			replay := func(m *Machine, why string) QueueResponse {
				t.Helper()
				before, held := mustSnapshot(t, m), len(m.state.DeadLetters)
				reply, err := DecodeResponse(m.Apply(encoded))
				require.NoError(t, err)
				require.Equal(t, before, mustSnapshot(t, m), "%s: a replay changes nothing", why)
				require.Len(t, m.state.DeadLetters, held, "%s: no second dead letter", why)
				return reply
			}
			recorded := func(m *Machine, why string) {
				t.Helper()
				reply := replay(m, why)
				require.NoError(t, reply.Err(), why)
				require.Len(t, m.state.DeadLetters, staged, why)
				require.Equal(t, first.Count, reply.Count, "%s: the recorded outcome", why)
			}
			restore := func(m *Machine) *Machine {
				t.Helper()
				state, refs := capture(t, m)
				restored := &Machine{}
				require.NoError(t, restored.RestoreRefs(state, refs, (&fakeJournal{}).spanHolds()))
				return restored
			}

			recorded(m, "the same sequence")
			m = restore(m)
			recorded(m, "after a snapshot round trip")
			renew := session
			renew.Kind, renew.Deadline = RenewQueueSession, deadLetterTestTime+1
			require.NoError(t, apply(t, m, renew).Err())
			recorded(m, "after a renewal")
			for seq := uint64(4); seq <= 6; seq++ {
				runSession(t, m, session, ClaimMessage, seq)
			}
			recorded(m, "after three later sequences")
			recorded(restore(m), "from the ring, after a snapshot round trip")

			released := restore(m)
			release := session
			release.Kind = ReleaseQueueSession
			require.NoError(t, apply(t, released, release).Err())
			require.ErrorIs(t, replay(released, "after a release").Err(), ErrSessionClosed)

			redeclared := restore(m)
			require.NoError(t, apply(t, redeclared, QueueCommand{Kind: DeleteQueue, Queue: queueName, Incarnation: session.Incarnation}).Err())
			require.NoError(t, apply(t, redeclared, QueueCommand{Kind: DeclareQueue, Queue: queueName}).Err())
			require.ErrorIs(t, replay(redeclared, "after a redeclare").Err(), ErrQueueIncarnation)

			for seq := uint64(7); seq <= 11; seq++ {
				runSession(t, m, session, ClaimMessage, seq)
			}
			require.ErrorIs(t, replay(m, "after eight later sequences").Err(), ErrStaleSequence)
		})
	}
}
