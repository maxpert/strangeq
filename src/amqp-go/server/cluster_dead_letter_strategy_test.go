package server

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// The dead-letter strategy as RabbitMQ 4.4.1 runs it. At-most-once, the
// default, is a stateless delivery (rabbit_dead_letter.erl:45): a classic
// target at its reject-publish limit drops it (rabbit_classic_queue.erl:461,
// rabbit_amqqueue_process.erl:781 and :908), and a quorum target enqueues it
// past the limit, untracked (rabbit_quorum_queue.erl:1367,
// rabbit_fifo.erl:2246-2272). At-least-once, only a quorum source with
// reject-publish (rabbit_quorum_queue.erl:2064), holds the dead letter and
// retries until a target takes it (rabbit_fifo_dlx_worker.erl).

// strategyTarget is the full dead-letter target: one message at a limit of one.
const strategyTarget = "dlq-full"

// strategyRig is one send path of the worker: the fixture and the shard the
// worker advances.
type strategyRig struct {
	b       *ClusterBroker
	advance func(deadLetterCursor) deadLetterCursor
	pending func() bool
	// prime runs before the rounds, to steer the worker onto its path.
	prime func(*testing.T)
}

type strategyPath struct {
	name string
	rig  func(t *testing.T) *strategyRig
}

// strategyPaths are the four ways a dead letter reaches its target: a copy or
// a by-reference move on the source's own shard, and a copy or a lend to
// another shard.
var strategyPaths = []strategyPath{
	{"same shard copy", func(t *testing.T) *strategyRig {
		b, f := newRefMoveFixture(t)
		return sameShardRig(t, b, f)
	}},
	{"same shard by reference", func(t *testing.T) *strategyRig {
		b, f := newRefMoveFixture(t)
		// Journal pressure on every copy sends the page by reference.
		f.setErrors(clusterraft.ErrQuotaPressure, nil)
		return sameShardRig(t, b, f)
	}},
	{"cross shard copy", func(t *testing.T) *strategyRig {
		b, f := newStrategyLendRig(t)
		return &strategyRig{b: b, pending: func() bool { return f.pending(f.s) }, advance: func(c deadLetterCursor) deadLetterCursor {
			c, _ = f.advance(t, b, lendCustodian, c)
			return c
		}}
	}},
	{"cross shard lend", func(t *testing.T) *strategyRig {
		b, f := newStrategyLendRig(t)
		r := &strategyRig{b: b, pending: func() bool { return f.pending(f.s) }}
		var armed deadLetterCursor
		r.prime = func(t *testing.T) {
			// One round with the copy refused for pressure opens the lend
			// window, and the rounds after it lend.
			armed = f.armed(t, b)
			f.setCopyErr(nil)
		}
		r.advance = func(c deadLetterCursor) deadLetterCursor {
			if armed.lendUntil != nil {
				c, armed = armed, deadLetterCursor{}
			}
			c, _ = f.advance(t, b, lendCustodian, c)
			return c
		}
		return r
	}},
}

// newStrategyLendRig is a two-machine fixture with nothing declared: the source
// on the custodian's shard, strategyTarget on the borrower's.
func newStrategyLendRig(t *testing.T) (*ClusterBroker, *lendFixture) {
	t.Helper()
	f := &lendFixture{
		s: &deadLetterWorkerFixture{}, d: &deadLetterWorkerFixture{},
		kinds: map[uint64]map[clusterqueue.QueueCommandKind]int{}, fences: map[uint64]int{},
	}
	return NewClusterBroker(f), f
}

// sameShardRig advances f's one shard.
func sameShardRig(t *testing.T, b *ClusterBroker, f *refMoveFixture) *strategyRig {
	return &strategyRig{b: b, pending: f.pending, advance: func(c deadLetterCursor) deadLetterCursor {
		c, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, c)
		return c
	}}
}

// atMostOnceSource dead-letters into strategyTarget with no strategy, which is
// at-most-once (rabbit_quorum_queue.erl:2073).
func atMostOnceSource() map[string]interface{} {
	return map[string]interface{}{"x-dead-letter-exchange": "", "x-dead-letter-routing-key": strategyTarget}
}

func fullTargetArgs(queueType string) map[string]interface{} {
	return map[string]interface{}{"x-queue-type": queueType, "x-max-length": int64(1), "x-overflow": "reject-publish"}
}

// stageIntoFullTarget declares the full target and the source, fills the
// target to its limit with "keep" and dead-letters "late" from the source.
func stageIntoFullTarget(t *testing.T, r *strategyRig, targetType string, sourceArgs map[string]interface{}) {
	t.Helper()
	_, err := r.b.DeclareQueue(strategyTarget, true, false, false, fullTargetArgs(targetType))
	require.NoError(t, err)
	require.NoError(t, r.b.PublishMessage("", strategyTarget, &protocol.Message{Body: []byte("keep"), MessageID: "keep"}))
	_, err = r.b.DeclareQueue("source", true, false, false, sourceArgs)
	require.NoError(t, err)
	rejectMessages(t, r.b, "source", [][]byte{[]byte("late")})
	require.True(t, r.pending(), "the source holds the dead letter")
	if r.prime != nil {
		r.prime(t)
	}
}

// rounds advances the worker from *cursor a fixed number of rounds: enough
// for every path to plan, send and settle, and for a held dead letter to be
// tried again.
func (r *strategyRig) rounds(cursor *deadLetterCursor) {
	for range 6 {
		*cursor = r.advance(*cursor)
	}
}

// holdsOver runs out every hold *cursor set: the worker's time-based waits,
// passed without a clock.
func holdsOver(cursor *deadLetterCursor) {
	cursor.lendSkipUntil, cursor.lendSkipFor, cursor.lendCapacityRuns = nil, nil, nil
	cursor.copyKeySkipUntil = nil
	cursor.refSkipUntil = time.Time{}
	if !cursor.retryAt.IsZero() {
		cursor.retryAt = time.Unix(1, 0)
	}
}

func consumedBodies(t *testing.T, b *ClusterBroker, queue string) []string {
	t.Helper()
	var bodies []string
	for _, body := range consume(t, b, queue, int(readyOf(t, b, queue))) {
		bodies = append(bodies, string(body))
	}
	return bodies
}
func TestClusterDeadLetterAtMostOnceIntoFullClassicTargetDrops(t *testing.T) {
	for _, path := range strategyPaths {
		t.Run(path.name, func(t *testing.T) {
			r := path.rig(t)
			stageIntoFullTarget(t, r, "classic", atMostOnceSource())
			var cursor deadLetterCursor
			r.rounds(&cursor)
			require.False(t, r.pending(), "the dead letter is settled at the source, not held")
			require.Equal(t, []string{"keep"}, consumedBodies(t, r.b, strategyTarget), "the full classic target dropped it")
			require.EqualValues(t, 1, r.b.DeadLetterDrops())

			holdsOver(&cursor)
			r.rounds(&cursor)
			require.Zero(t, readyOf(t, r.b, strategyTarget), "a dropped dead letter is never delivered later")
		})
	}
}

func TestClusterDeadLetterAtMostOnceIntoFullQuorumTargetExceedsLimit(t *testing.T) {
	for _, path := range strategyPaths {
		t.Run(path.name, func(t *testing.T) {
			r := path.rig(t)
			stageIntoFullTarget(t, r, "quorum", atMostOnceSource())
			r.rounds(&deadLetterCursor{})
			require.False(t, r.pending(), "the dead letter is settled at the source")
			require.Equal(t, []string{"keep", "late"}, consumedBodies(t, r.b, strategyTarget),
				"a quorum target takes an untracked dead letter past its reject-publish limit")
			require.Zero(t, r.b.DeadLetterDrops())
		})
	}
}

func TestClusterDeadLetterAtLeastOnceIntoFullTargetHolds(t *testing.T) {
	for _, targetType := range []string{"classic", "quorum"} {
		for _, path := range strategyPaths {
			t.Run(targetType+"/"+path.name, func(t *testing.T) {
				r := path.rig(t)
				stageIntoFullTarget(t, r, targetType, refPolicy(strategyTarget))
				var cursor deadLetterCursor
				r.rounds(&cursor)
				require.True(t, r.pending(), "at-least-once holds the refused dead letter")
				require.Equal(t, []string{"keep"}, consumedBodies(t, r.b, strategyTarget), "the target stays at its limit")
				require.Zero(t, r.b.DeadLetterDrops())

				holdsOver(&cursor)
				r.rounds(&cursor)
				require.False(t, r.pending(), "with room, the held dead letter is delivered")
				require.Equal(t, []string{"late"}, consumedBodies(t, r.b, strategyTarget))
			})
		}
	}
}

// An at-least-once batch that a target takes in part, the rest refused at its
// reject-publish limit, settles the part it took: the source gets a receipt
// for it and holds only the refused rest.
func TestClusterDeadLetterAtLeastOnceBatchIntoFillingTargetSettlesTheTakenPart(t *testing.T) {
	b, f := newStrategyLendRig(t)
	_, err := b.DeclareQueue(strategyTarget, true, false, false, fullTargetArgs("classic"))
	require.NoError(t, err)
	_, err = b.DeclareQueue("source", true, false, false, refPolicy(strategyTarget))
	require.NoError(t, err)
	rejectMessages(t, b, "source", [][]byte{[]byte("first"), []byte("second")})

	cursor, _ := f.advance(t, b, lendCustodian, deadLetterCursor{})
	require.Equal(t, 1, f.count(lendBorrower, clusterqueue.PublishDeadLetterBatch), "one batch carried both")
	require.EqualValues(t, 1, readyOf(t, b, strategyTarget), "the target took one, to its limit")
	require.Len(t, cursor.receipts, 1, "the taken dead letter is receipted, the refused one is held")
}

// observeWarnings sends b's log to an observer and returns the messages of the
// warnings it got so far.
func observeWarnings(b *ClusterBroker) func() []string {
	core, logs := observer.New(zap.WarnLevel)
	b.log = zap.New(core)
	return func() []string {
		entries := logs.All()
		messages := make([]string, 0, len(entries))
		for i := range entries {
			messages = append(messages, entries[i].Message)
		}
		return messages
	}
}

// A quorum queue declared at-least-once without reject-publish is accepted
// and runs at-most-once, with RabbitMQ's WARNING (rabbit_quorum_queue.erl
// dlh/5, :2066-2072): its dead letter into a full classic target is dropped.
func TestRMQParity_AtLeastOnceWithoutRejectPublishFallsBackToAtMostOnce(t *testing.T) {
	for _, path := range strategyPaths {
		t.Run(path.name, func(t *testing.T) {
			r := path.rig(t)
			warnings := observeWarnings(r.b)
			stageIntoFullTarget(t, r, "classic", map[string]interface{}{
				"x-queue-type": "quorum", "x-dead-letter-exchange": "", "x-dead-letter-routing-key": strategyTarget,
				"x-dead-letter-strategy": "at-least-once",
			})
			require.Equal(t, []string{"Falling back to dead-letter-strategy at-most-once for queue 'source' in vhost '/' " +
				"because configured dead-letter-strategy at-least-once is incompatible with effective overflow strategy drop-head. " +
				"To enable dead-letter-strategy at-least-once, set overflow strategy to reject-publish."}, warnings())

			r.rounds(&deadLetterCursor{})
			require.False(t, r.pending(), "at-most-once: the dead letter is settled at the source")
			require.Equal(t, []string{"keep"}, consumedBodies(t, r.b, strategyTarget), "the full classic target dropped it")
			require.EqualValues(t, 1, r.b.DeadLetterDrops())
		})
	}
}

// A quorum queue with a dead-letter strategy and no dead-letter exchange is
// accepted with dead-lettering off and RabbitMQ's WARNING
// (rabbit_quorum_queue.erl dlh/5, :2058-2063): a rejected message is gone.
func TestRMQParity_DeadLetterStrategyWithoutExchangeDisablesDeadLettering(t *testing.T) {
	b, f := newRefMoveFixture(t)
	warnings := observeWarnings(b)
	var want []string
	for _, strategy := range []string{"at-least-once", "at-most-once"} {
		name := "q-" + strategy
		_, err := b.DeclareQueue(name, true, false, false, map[string]interface{}{
			"x-queue-type": "quorum", "x-overflow": "reject-publish", "x-dead-letter-strategy": strategy,
		})
		require.NoError(t, err)
		want = append(want, "Disabling dead-lettering for queue '"+name+"' in vhost '/' despite configured dead-letter-strategy '"+
			strategy+"' because dead-letter-exchange is not configured.")
		rejectMessages(t, b, name, [][]byte{[]byte("gone")})
		require.False(t, f.pending(), "%s: nothing is dead-lettered", strategy)
		require.Zero(t, readyOf(t, b, name))
	}
	require.Equal(t, want, warnings())
}

// sourceArgs dead-letters through "dlx" with key "dead": a classic queue,
// at-most-once, or a quorum queue with the effective at-least-once strategy
// (rabbit_quorum_queue.erl:2064).
func sourceArgs(atMostOnce bool) map[string]interface{} {
	if atMostOnce {
		return map[string]interface{}{"x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "dead"}
	}
	return map[string]interface{}{
		"x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "dead",
		"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	}
}

// An at-most-once dead letter that reaches no queue is gone: RabbitMQ routes it
// once and delivers to what it found (rabbit_dead_letter.erl publish/5), and a
// dead-letter exchange that does not exist routes nowhere
// (rabbit_quorum_queue.erl:2088-2093). At-least-once keeps it until a route
// appears (rabbit_fifo_dlx_worker.erl:300-306, :357-360).
func TestClusterDeadLetterAtMostOnceNoRouteDrops(t *testing.T) {
	for _, tc := range []struct {
		name       string
		declare    bool
		atMostOnce bool
	}{
		{"at-most-once exchange bound to nothing", true, true},
		{"at-most-once exchange missing", false, true},
		{"at-least-once exchange bound to nothing", true, false},
		{"at-least-once exchange missing", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, f := newRefMoveFixture(t)
			if tc.declare {
				require.NoError(t, b.DeclareExchange("dlx", "direct", true, false, false, nil))
			}
			_, err := b.DeclareQueue("source", true, false, false, sourceArgs(tc.atMostOnce))
			require.NoError(t, err)
			rejectMessages(t, b, "source", [][]byte{[]byte("late")})
			r := sameShardRig(t, b, f)
			var cursor deadLetterCursor
			r.rounds(&cursor)
			if tc.atMostOnce {
				require.False(t, f.pending(), "the unrouted dead letter is dropped")
				require.EqualValues(t, 1, b.DeadLetterDrops())
				return
			}
			require.True(t, f.pending(), "at-least-once holds an unrouted dead letter")
			require.Zero(t, b.DeadLetterDrops())
			if !tc.declare {
				require.NoError(t, b.DeclareExchange("dlx", "direct", true, false, false, nil))
			}
			_, err = b.DeclareQueue("dlq", true, false, false, nil)
			require.NoError(t, err)
			require.NoError(t, b.BindQueue("dlq", "dlx", "dead", nil))
			holdsOver(&cursor)
			r.rounds(&cursor)
			require.False(t, f.pending(), "once routed, the held dead letter is delivered")
			require.Equal(t, []string{"late"}, consumedBodies(t, b, "dlq"))
		})
	}
}

// A destination planned while it was routed, and unbound before the dead
// letter reached it: at-most-once drops it there and still delivers to the
// destinations the route reaches. At-least-once keeps it for the rebind.
func TestClusterDeadLetterAtMostOnceUnroutedPlanDrops(t *testing.T) {
	for _, tc := range []struct {
		name       string
		atMostOnce bool
	}{
		{"at-most-once", true},
		{"at-least-once", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, f := newRefMoveFixture(t)
			require.NoError(t, b.DeclareExchange("dlx", "direct", true, false, false, nil))
			for _, q := range []string{"dlq-a", "dlq-b"} {
				_, err := b.DeclareQueue(q, true, false, false, nil)
				require.NoError(t, err)
				require.NoError(t, b.BindQueue(q, "dlx", "dead", nil))
			}
			_, err := b.DeclareQueue("source", true, false, false, sourceArgs(tc.atMostOnce))
			require.NoError(t, err)
			rejectMessages(t, b, "source", [][]byte{[]byte("late")})
			r := sameShardRig(t, b, f)

			// Journal pressure refuses every send, so the round commits only
			// the plan for both destinations.
			f.setErrors(clusterraft.ErrQuotaPressure, clusterraft.ErrQuotaPressure)
			cursor := r.advance(deadLetterCursor{})
			require.True(t, f.pending())
			require.Zero(t, readyOf(t, b, "dlq-a")+readyOf(t, b, "dlq-b"), "nothing was delivered")
			require.NoError(t, b.UnbindQueue("dlq-b", "dlx", "dead"))
			f.setErrors(nil, nil)
			holdsOver(&cursor)
			r.rounds(&cursor)
			require.Equal(t, []string{"late"}, consumedBodies(t, b, "dlq-a"), "the routed destination gets it")
			if tc.atMostOnce {
				require.False(t, f.pending(), "the unrouted destination is dropped")
				require.EqualValues(t, 1, b.DeadLetterDrops())
				require.Zero(t, readyOf(t, b, "dlq-b"))
				return
			}
			require.True(t, f.pending(), "at-least-once holds the unrouted destination")
			require.NoError(t, b.BindQueue("dlq-b", "dlx", "dead", nil))
			holdsOver(&cursor)
			r.rounds(&cursor)
			require.False(t, f.pending())
			require.Equal(t, []string{"late"}, consumedBodies(t, b, "dlq-b"))
		})
	}
}
