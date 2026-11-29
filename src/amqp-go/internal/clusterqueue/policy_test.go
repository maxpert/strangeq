package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

const testBaseUnixNS int64 = 1_700_000_000_000_000_000 // 1_700_000_000_000 ms

func msToNS(ms int64) int64 { return testBaseUnixNS + ms*1_000_000 }

func TestPolicyMessageTTLAndPerMessageExpirationDeterministic(t *testing.T) {
	m := &Machine{}
	q := apply(t, m, QueueCommand{
		Kind:      DeclareQueue,
		Queue:     queueName,
		NowUnixNS: msToNS(0),
		QueueSpec: QueueSpec{Policy: &QueuePolicySpec{MessageTTLMS: 500, HasMessageTTL: true}},
	})
	require.NoError(t, q.Err())
	inc := q.Queue.Incarnation

	// Message 1: queue TTL only -> expires at +500ms.
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: PublishMessage, Queue: queueName, Incarnation: inc,
		Body: []byte("m1-qttl"), NowUnixNS: msToNS(100),
	}).Err())
	// Message 2: per-message expiration shorter (+200ms -> expires at +300ms).
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: PublishMessage, Queue: queueName, Incarnation: inc,
		Body: []byte("m2-shorter"), NowUnixNS: msToNS(100),
		PublishTTL: &PublishTTL{ExpiresAtUnixMS: (msToNS(100) / 1_000_000) + 200},
	}).Err())
	// Message 3: per-message expiration longer (+2000ms), clamped to queue TTL (+500ms -> +600ms).
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: PublishMessage, Queue: queueName, Incarnation: inc,
		Body: []byte("m3-clamped"), NowUnixNS: msToNS(100),
		PublishTTL: &PublishTTL{ExpiresAtUnixMS: (msToNS(100) / 1_000_000) + 2000},
	}).Err())

	// Snapshot/restore round-trip preserves ExpiresAtUnixMS and policy fields.
	snap := mustSnapshot(t, m)
	restored := &Machine{}
	require.NoError(t, restored.Restore(snap))
	require.Equal(t, snap, mustSnapshot(t, restored))

	// Open a pull session and claim at +599ms: m1 (expires at 600ms) is still alive,
	// m2 (expires at 300ms) is behind m1 (head-of-queue semantics), m3 expires at 600ms.
	sess := QueueCommand{
		Kind: OpenQueueSession, Queue: queueName, Incarnation: inc,
		Session: 1, Owner: "c1", Prefetch: 10, Consumer: true, Deadline: msToNS(60_000),
	}
	require.NoError(t, apply(t, restored, sess).Err())

	claim1 := sess
	claim1.Kind, claim1.Sequence, claim1.NowUnixNS = ClaimMessage, 1, msToNS(599)
	r1 := apply(t, restored, claim1)
	require.NoError(t, r1.Err())
	require.Equal(t, "m1-qttl", string(r1.Result.Delivery.Body))

	// Now m2 (expired at 300ms) is at head of Ready; ClaimMessage at 599ms skips m2 and returns m3!
	claim2 := sess
	claim2.Kind, claim2.Sequence, claim2.NowUnixNS = ClaimMessage, 2, msToNS(599)
	r2 := apply(t, restored, claim2)
	require.NoError(t, r2.Err())
	require.Equal(t, "m3-clamped", string(r2.Result.Delivery.Body))
	require.Zero(t, r2.Queue.Ready)

	// Publish two more messages and check DescribeQueue + ExpireSessions deterministic cleanup.
	require.NoError(t, apply(t, restored, QueueCommand{
		Kind: PublishMessage, Queue: queueName, Incarnation: inc,
		Body: []byte("m4-exp"), NowUnixNS: msToNS(700),
	}).Err())
	require.NoError(t, apply(t, restored, QueueCommand{
		Kind: PublishMessage, Queue: queueName, Incarnation: inc,
		Body: []byte("m5-exp"), NowUnixNS: msToNS(800),
	}).Err())

	desc := apply(t, restored, QueueCommand{Kind: DescribeQueue, Queue: queueName, NowUnixNS: msToNS(1200)})
	require.NoError(t, desc.Err())
	require.EqualValues(t, 1, desc.Queue.Ready, "m4 expired at 1200ms, m5 expires at 1300ms")

	require.Zero(t, apply(t, restored, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(1300)}).Count)
	desc2 := apply(t, restored, QueueCommand{Kind: DescribeQueue, Queue: queueName})
	require.NoError(t, desc2.Err())
	require.Zero(t, desc2.Queue.Ready, "m5 expired during ExpireSessions")
}

func TestPolicyZeroMessageTTLAndClaimBatchExpiry(t *testing.T) {
	m := &Machine{}
	q := apply(t, m, QueueCommand{
		Kind:      DeclareQueue,
		Queue:     queueName,
		NowUnixNS: msToNS(0),
		QueueSpec: QueueSpec{Policy: &QueuePolicySpec{MessageTTLMS: 0, HasMessageTTL: true}},
	})
	require.NoError(t, q.Err())
	inc := q.Queue.Incarnation

	require.NoError(t, apply(t, m, QueueCommand{
		Kind: PublishMessage, Queue: queueName, Incarnation: inc,
		Body: []byte("zero-ttl"), NowUnixNS: msToNS(10),
	}).Err())
	sess := QueueCommand{
		Kind: OpenQueueSession, Queue: queueName, Incarnation: inc,
		Session: 1, Owner: "c1", Prefetch: 10, Consumer: true, Deadline: msToNS(60_000),
	}
	require.NoError(t, apply(t, m, sess).Err())

	claim := sess
	claim.Kind, claim.Sequence, claim.NowUnixNS = ClaimMessage, 1, msToNS(10)
	require.ErrorIs(t, apply(t, m, claim).Err(), ErrEmpty)

	// Per-message TTL in a batch on a queue with no queue TTL.
	m2 := &Machine{}
	q2 := apply(t, m2, QueueCommand{Kind: DeclareQueue, Queue: queueName, NowUnixNS: msToNS(0)})
	require.NoError(t, q2.Err())
	inc2 := q2.Queue.Incarnation
	wire, err := EncodePublishBatchRecords(queueName, inc2, []PublishRecord{
		{Body: []byte("keep-1"), NowUnixNS: msToNS(0), ExpiresAtUnixMS: (msToNS(0) / 1_000_000) + 1000},
		{Body: []byte("expired-mid"), NowUnixNS: msToNS(0), ExpiresAtUnixMS: (msToNS(0) / 1_000_000) + 100},
		{Body: []byte("keep-2"), NowUnixNS: msToNS(0)},
	})
	require.NoError(t, err)
	resp, err := DecodeResponse(m2.Apply(wire))
	require.NoError(t, err)
	require.NoError(t, resp.Err())

	sess2 := QueueCommand{
		Kind: OpenQueueSession, Queue: queueName, Incarnation: inc2,
		Session: 1, Owner: "c1", Prefetch: 10, Consumer: true, Deadline: msToNS(60_000),
	}
	require.NoError(t, apply(t, m2, sess2).Err())
	batch := QueueCommand{
		Kind: ClaimBatch, Queue: queueName, Incarnation: inc2,
		Session: 1, Owner: "c1", Sequence: 1,
		ClaimLimit: 10, ClaimBytes: 1024, NowUnixNS: msToNS(500),
	}
	claimed := apply(t, m2, batch)
	require.NoError(t, claimed.Err())
	require.Len(t, claimed.Deliveries, 2)
	require.Equal(t, "keep-1", string(claimed.Deliveries[0].Body))
	require.Equal(t, "keep-2", string(claimed.Deliveries[1].Body))
}

func TestPolicyQueueExpiresOnlyWhenUnused(t *testing.T) {
	m := &Machine{}
	q := apply(t, m, QueueCommand{
		Kind:      DeclareQueue,
		Queue:     queueName,
		NowUnixNS: msToNS(100),
		QueueSpec: QueueSpec{Policy: &QueuePolicySpec{QueueExpiresMS: 1000}},
	})
	require.NoError(t, q.Err())
	inc := q.Queue.Incarnation

	// Before expiry (100 + 999 = 1099ms): queue survives.
	apply(t, m, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(1099)})
	require.NoError(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Err())

	// Publish refreshes activity to 1050ms; at 1100ms queue survives.
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: PublishMessage, Queue: queueName, Incarnation: inc,
		Body: []byte("msg"), NowUnixNS: msToNS(1050),
	}).Err())
	apply(t, m, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(1100)})
	require.NoError(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Err())

	// Open a session at 1200ms: even after 3000ms (> QueueExpiresMS), queue MUST NOT expire while session exists.
	sess := QueueCommand{
		Kind: OpenQueueSession, Queue: queueName, Incarnation: inc,
		Session: 1, Owner: "c1", Prefetch: 1, Consumer: true,
		Deadline: msToNS(10_000), NowUnixNS: msToNS(1200),
	}
	require.NoError(t, apply(t, m, sess).Err())
	apply(t, m, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(5000)})
	require.NoError(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Err())

	// Snapshot/restore preserves LastActiveUnixNS and QueueExpiresMS.
	restored := &Machine{}
	require.NoError(t, restored.Restore(mustSnapshot(t, m)))

	// Release session at 6000ms -> queue becomes unused at 6000ms.
	rel := sess
	rel.Kind, rel.NowUnixNS = ReleaseQueueSession, msToNS(6000)
	require.NoError(t, apply(t, restored, rel).Err())

	// At 6999ms: still alive; at 7000ms: auto-deleted and message body purged.
	apply(t, restored, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(6999)})
	require.NoError(t, apply(t, restored, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Err())

	apply(t, restored, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(7000)})
	require.ErrorIs(t, apply(t, restored, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Err(), ErrQueueNotFound)
	require.Zero(t, restored.state.messages)
	require.Zero(t, restored.state.bodies)
}

func TestPolicyMaxLengthAndMaxLengthBytesDropHeadAndRejectPublish(t *testing.T) {
	t.Run("drop-head count and bytes", func(t *testing.T) {
		m := &Machine{}
		q := apply(t, m, QueueCommand{
			Kind:  DeclareQueue,
			Queue: queueName,
			QueueSpec: QueueSpec{Policy: &QueuePolicySpec{
				MaxLength: 3, HasMaxLength: true,
				MaxLengthBytes: 10, HasMaxLengthBytes: true,
				Overflow: "drop-head",
			}},
		})
		require.NoError(t, q.Err())
		inc := q.Queue.Incarnation

		for _, b := range []string{"aaaa", "bbbb", "cccc"} {
			require.NoError(t, apply(t, m, QueueCommand{
				Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte(b),
			}).Err())
		}
		// Total 12 bytes > 10: evicts "aaaa" -> remaining {"bbbb", "cccc"} (8 bytes).
		desc := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName})
		require.EqualValues(t, 2, desc.Queue.Ready)

		// Publish 3 tiny messages to test count eviction: "d", "e" -> count 4 > 3 evicts "bbbb".
		require.NoError(t, apply(t, m, QueueCommand{
			Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte("d"),
		}).Err())
		require.NoError(t, apply(t, m, QueueCommand{
			Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte("e"),
		}).Err())

		sess := QueueCommand{
			Kind: OpenQueueSession, Queue: queueName, Incarnation: inc,
			Session: 1, Owner: "c1", Prefetch: 10, Consumer: true, Deadline: msToNS(60_000),
		}
		require.NoError(t, apply(t, m, sess).Err())
		var got []string
		for seq := uint64(1); seq <= 3; seq++ {
			c := sess
			c.Kind, c.Sequence = ClaimMessage, seq
			got = append(got, string(apply(t, m, c).Result.Delivery.Body))
		}
		require.Equal(t, []string{"cccc", "d", "e"}, got)
	})

	t.Run("reject-publish count and bytes", func(t *testing.T) {
		m := &Machine{}
		q := apply(t, m, QueueCommand{
			Kind:  DeclareQueue,
			Queue: queueName,
			QueueSpec: QueueSpec{Policy: &QueuePolicySpec{
				MaxLength: 2, HasMaxLength: true,
				MaxLengthBytes: 10, HasMaxLengthBytes: true,
				Overflow: "reject-publish",
			}},
		})
		require.NoError(t, q.Err())
		inc := q.Queue.Incarnation

		require.NoError(t, apply(t, m, QueueCommand{
			Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte("12345"),
		}).Err())
		require.NoError(t, apply(t, m, QueueCommand{
			Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte("67890"),
		}).Err())
		// At limit (count=2, bytes=10): next publish fails with ErrMaxLength, existing messages untouched.
		require.ErrorIs(t, apply(t, m, QueueCommand{
			Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte("x"),
		}).Err(), ErrMaxLength)
		desc := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName})
		require.EqualValues(t, 2, desc.Queue.Ready)

		// Byte limit alone rejects once readyBytes >= MaxLengthBytes.
		mBytes := &Machine{}
		qb := apply(t, mBytes, QueueCommand{
			Kind:  DeclareQueue,
			Queue: queueName,
			QueueSpec: QueueSpec{Policy: &QueuePolicySpec{
				MaxLengthBytes: 8, HasMaxLengthBytes: true,
				Overflow: "reject-publish",
			}},
		})
		require.NoError(t, qb.Err())
		require.NoError(t, apply(t, mBytes, QueueCommand{
			Kind: PublishMessage, Queue: queueName, Incarnation: qb.Queue.Incarnation, Body: []byte("123456789"),
		}).Err(), "single oversize body into empty queue is accepted")
		require.ErrorIs(t, apply(t, mBytes, QueueCommand{
			Kind: PublishMessage, Queue: queueName, Incarnation: qb.Queue.Incarnation, Body: []byte("x"),
		}).Err(), ErrMaxLength)
	})
}

func TestPolicyDeadLetteringOnExpiredMaxLenAndAtMostOnceNonDurable(t *testing.T) {
	m := &Machine{}
	// Non-durable queue with at-most-once DLX, TTL, and drop-head max-length.
	q := apply(t, m, QueueCommand{
		Kind:      DeclareQueue,
		Queue:     queueName,
		NowUnixNS: msToNS(0),
		QueueSpec: QueueSpec{
			Durable:    false,
			DeadLetter: &DeadLetterPolicy{Exchange: "dlx", RoutingKey: "dead", HasRoutingKey: true},
			Policy: &QueuePolicySpec{
				DeadLetterStrategy: "at-most-once",
				MessageTTLMS:       500, HasMessageTTL: true,
				MaxLength: 2, HasMaxLength: true,
				Overflow: "drop-head",
			},
		},
	})
	require.NoError(t, q.Err())
	inc := q.Queue.Incarnation

	// at-least-once on a non-durable queue must still be rejected.
	require.ErrorIs(t, apply(t, m, QueueCommand{
		Kind:  DeclareQueue,
		Queue: "/bad-alo",
		QueueSpec: QueueSpec{
			Durable:    false,
			DeadLetter: &DeadLetterPolicy{Exchange: "dlx"},
			Policy:     &QueuePolicySpec{DeadLetterStrategy: "at-least-once"},
		},
	}).Err(), ErrInvalidCommand)

	// Publish 3 messages at t=100ms: msg1 is evicted by max-length -> staged with reason "maxlen".
	for _, body := range []string{"m1", "m2", "m3"} {
		require.NoError(t, apply(t, m, QueueCommand{
			Kind: PublishMessage, Queue: queueName, Incarnation: inc,
			Body: []byte(body), NowUnixNS: msToNS(100),
		}).Err())
	}
	require.True(t, m.HasDeadLetters())
	require.Len(t, m.state.DeadLetters, 1)
	require.Equal(t, "maxlen", m.state.DeadLetters[1].Reason)
	require.Equal(t, "m1", string(m.state.DeadLetters[1].Message.Body))

	// Advance clock to t=600ms via ExpireSessions: m2 and m3 expire -> staged with reason "expired".
	apply(t, m, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(600)})
	desc := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName})
	require.Zero(t, desc.Queue.Ready)
	require.Len(t, m.state.DeadLetters, 3)
	require.Equal(t, "expired", m.state.DeadLetters[2].Reason)
	require.Equal(t, "m2", string(m.state.DeadLetters[2].Message.Body))
	require.Equal(t, "expired", m.state.DeadLetters[3].Reason)
	require.Equal(t, "m3", string(m.state.DeadLetters[3].Message.Body))

	// Snapshot/restore round-trip preserves DeadLetterTransfer.Reason.
	restored := &Machine{}
	require.NoError(t, restored.Restore(mustSnapshot(t, m)))
	require.Equal(t, "maxlen", restored.state.DeadLetters[1].Reason)
	require.Equal(t, "expired", restored.state.DeadLetters[2].Reason)
	require.Equal(t, "expired", restored.state.DeadLetters[3].Reason)

	// reject-publish-dlx stages the refused message with reason "maxlen" and returns ErrMaxLength.
	const rpQueue = "/rp-dlx"
	rp := apply(t, restored, QueueCommand{
		Kind:      DeclareQueue,
		Queue:     rpQueue,
		NowUnixNS: msToNS(0),
		QueueSpec: QueueSpec{
			Durable:    false,
			DeadLetter: &DeadLetterPolicy{Exchange: "dlx"},
			Policy: &QueuePolicySpec{
				DeadLetterStrategy: "at-most-once",
				MaxLength:          1, HasMaxLength: true,
				Overflow: "reject-publish-dlx",
			},
		},
	})
	require.NoError(t, rp.Err())
	require.NoError(t, apply(t, restored, QueueCommand{
		Kind: PublishMessage, Queue: rpQueue, Incarnation: rp.Queue.Incarnation,
		Body: []byte("kept"), NowUnixNS: msToNS(10),
	}).Err())
	require.ErrorIs(t, apply(t, restored, QueueCommand{
		Kind: PublishMessage, Queue: rpQueue, Incarnation: rp.Queue.Incarnation,
		Body: []byte("refused"), NowUnixNS: msToNS(20),
	}).Err(), ErrMaxLength)
	require.Len(t, restored.state.DeadLetters, 4)
	require.Equal(t, "maxlen", restored.state.DeadLetters[4].Reason)
	require.Equal(t, "refused", string(restored.state.DeadLetters[4].Message.Body))
}
