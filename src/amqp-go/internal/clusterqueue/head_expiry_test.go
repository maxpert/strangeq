package clusterqueue

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// headLog records what a machine tells its head expiry watcher.
type headLog []string

func (l *headLog) HeadExpiry(queue string, incarnation QueueID, atMS int64) {
	*l = append(*l, fmt.Sprintf("%s#%d@%d", queue, incarnation, atMS))
}

// take returns the calls since the last take.
func (l *headLog) take() []string {
	calls := *l
	*l = nil
	return calls
}

// at is how the watcher hears that queueName's head expires ms past the test base (0: none).
func at(incarnation QueueID, ms int64) string {
	exp := int64(0)
	if ms != 0 {
		exp = msToNS(ms) / 1_000_000
	}
	return fmt.Sprintf("%s#%d@%d", queueName, incarnation, exp)
}

// The watcher hears each head expiry change once, after the command that
// made it: a publish into an empty queue, a requeue that puts an earlier
// expiry back at the head, the head leaving, the queue emptying or being
// deleted. A publish behind an unchanged head tells it nothing, so the node
// resets no timer per publish. A restore tells it the restored heads.
func TestHeadExpiryWatcherHearsEachHeadChange(t *testing.T) {
	m := &Machine{}
	var log headLog
	m.WatchHeadExpiry(&log)
	inc := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName, NowUnixNS: msToNS(0),
		QueueSpec: QueueSpec{Policy: &QueuePolicySpec{MessageTTLMS: 1000, HasMessageTTL: true}}}).Queue.Incarnation
	require.Empty(t, log.take(), "an empty queue has no head")

	publish := func(nowMS, expiresInMS int64) {
		t.Helper()
		c := QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte("m"), NowUnixNS: msToNS(nowMS)}
		if expiresInMS > 0 {
			c.PublishTTL = &PublishTTL{ExpiresAtUnixMS: msToNS(nowMS)/1_000_000 + expiresInMS}
		}
		require.NoError(t, apply(t, m, c).Err())
	}
	publish(0, 0)
	require.Equal(t, []string{at(inc, 1000)}, log.take(), "the first message is the head")
	publish(10, 100)
	publish(20, 0)
	require.Empty(t, log.take(), "publishes behind the head, even one expiring sooner, change no head")

	session := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: inc, Session: 1, Owner: "c",
		Prefetch: 1, Consumer: true, Deadline: msToNS(60_000)}
	require.NoError(t, apply(t, m, session).Err())
	claim := session
	claim.Kind, claim.Sequence, claim.NowUnixNS = ClaimMessage, 1, msToNS(30)
	claimed := apply(t, m, claim)
	require.NoError(t, claimed.Err())
	require.Equal(t, []string{at(inc, 110)}, log.take(), "the claim makes the 110 ms message the head")

	requeue := session
	requeue.Kind, requeue.Sequence, requeue.Attempt = RequeueMessage, 2, claimed.Result.Delivery.Attempt
	require.NoError(t, apply(t, m, requeue).Err())
	require.Equal(t, []string{at(inc, 1000)}, log.take(),
		"the requeued message, older, is the head again with its own expiry")

	// ExpireMessages at 1000 ms drops the head and the 110 ms message behind
	// it; the 1020 ms message is the head.
	require.NoError(t, apply(t, m, QueueCommand{Kind: ExpireMessages, Queue: queueName, Incarnation: inc, NowUnixNS: msToNS(1000)}).Err())
	require.Equal(t, []string{at(inc, 1020)}, log.take())

	snap := mustSnapshot(t, m)
	require.NoError(t, apply(t, m, QueueCommand{Kind: DeleteQueue, Queue: queueName, Incarnation: inc}).Err())
	require.Equal(t, []string{at(inc, 0)}, log.take(), "a deleted queue has no head")

	require.NoError(t, m.Restore(snap))
	require.Equal(t, []string{at(inc, 1020)}, log.take(), "a restore tells the restored heads")
	require.NoError(t, apply(t, m, QueueCommand{Kind: ExpireMessages, Queue: queueName, Incarnation: inc, NowUnixNS: msToNS(1020)}).Err())
	require.Equal(t, []string{at(inc, 0)}, log.take(), "an emptied queue has no head")
}

// ExpireMessages is RabbitMQ's expire_msgs timeout: it drops only expired
// messages at the head, at the clock it carries. It is not a session sweep:
// no lease ends and no dedupe tick passes.
func TestExpireMessagesExpiresOnlyTheDueHead(t *testing.T) {
	m := &Machine{}
	inc := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName, NowUnixNS: msToNS(0)}).Queue.Incarnation
	for _, expiresInMS := range []int64{500, 100} {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: inc,
			Body: []byte("m"), NowUnixNS: msToNS(0), PublishTTL: &PublishTTL{ExpiresAtUnixMS: msToNS(0)/1_000_000 + expiresInMS}}).Err())
	}
	session := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: inc, Session: 1, Owner: "c",
		Deadline: msToNS(200)}
	require.NoError(t, apply(t, m, session).Err())
	tick := m.state.DedupTick

	expire := func(nowMS int64) uint64 {
		t.Helper()
		require.NoError(t, apply(t, m, QueueCommand{Kind: ExpireMessages, Queue: queueName, Incarnation: inc, NowUnixNS: msToNS(nowMS)}).Err())
		return apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue.Ready
	}
	require.EqualValues(t, 2, expire(499), "the 100 ms message waits behind the 500 ms head")
	require.EqualValues(t, 0, expire(500), "the head leaves at 500 ms and the expired message behind it with it")
	require.Contains(t, m.state.Queues[queueName].Sessions, SessionID(1), "the session's lease ended at 200 ms, but no sweep ran")
	require.Equal(t, tick, m.state.DedupTick, "ExpireMessages is no dedupe tick")

	require.ErrorIs(t, apply(t, m, QueueCommand{Kind: ExpireMessages, Queue: queueName, Incarnation: inc + 1, NowUnixNS: msToNS(600)}).Err(),
		ErrQueueIncarnation)
	for name, c := range map[string]QueueCommand{
		"no clock":       {Kind: ExpireMessages, Queue: queueName, Incarnation: inc},
		"no incarnation": {Kind: ExpireMessages, Queue: queueName, NowUnixNS: 1},
		"no queue":       {Kind: ExpireMessages, Incarnation: inc, NowUnixNS: 1},
		"a session":      {Kind: ExpireMessages, Queue: queueName, Incarnation: inc, NowUnixNS: 1, Session: 1, Owner: "c"},
		"a deadline":     {Kind: ExpireMessages, Queue: queueName, Incarnation: inc, NowUnixNS: 1, Deadline: 1},
	} {
		require.False(t, validCommandPayload(c), name)
	}
}
