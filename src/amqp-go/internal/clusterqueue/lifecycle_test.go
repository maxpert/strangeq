package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAutoDeleteQueueOnlyAfterFirstConsumerAndOnLastRelease(t *testing.T) {
	m := &Machine{}
	decl := apply(t, m, QueueCommand{
		Kind:      DeclareQueue,
		Queue:     "ad-q",
		NowUnixNS: msToNS(0),
		QueueSpec: QueueSpec{AutoDelete: true},
	})
	require.NoError(t, decl.Err())
	inc := decl.Queue.Incarnation

	// Publish a message with an expiration so we verify purge + expiration cleanup on auto-delete.
	require.NoError(t, apply(t, m, QueueCommand{
		Kind:        PublishMessage,
		Queue:       "ad-q",
		Incarnation: inc,
		Body:        []byte("payload"),
		NowUnixNS:   msToNS(10),
		PublishTTL:  &PublishTTL{ExpiresAtUnixMS: (msToNS(10) / 1_000_000) + 60_000},
	}).Err())

	// ExpireSessions before any consumer has ever connected must NOT delete the queue.
	require.Zero(t, apply(t, m, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(50)}).Count)
	require.NoError(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: "ad-q"}).Err())

	// Opening and releasing a non-consumer (basic.get) session must NOT trigger auto-delete.
	getSess := QueueCommand{
		Kind: OpenQueueSession, Queue: "ad-q", Incarnation: inc,
		Session: 1, Owner: "getter", Prefetch: 10, Consumer: false, Deadline: msToNS(60_000),
	}
	require.NoError(t, apply(t, m, getSess).Err())
	relGet := getSess
	relGet.Kind = ReleaseQueueSession
	require.NoError(t, apply(t, m, relGet).Err())
	require.NoError(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: "ad-q"}).Err())

	// Open two consumer sessions; releasing the first keeps the queue alive.
	c1 := QueueCommand{
		Kind: OpenQueueSession, Queue: "ad-q", Incarnation: inc,
		Session: 2, Owner: "c1", Prefetch: 4, Consumer: true, Deadline: msToNS(60_000),
	}
	c2 := QueueCommand{
		Kind: OpenQueueSession, Queue: "ad-q", Incarnation: inc,
		Session: 3, Owner: "c2", Prefetch: 4, Consumer: true, Deadline: msToNS(60_000),
	}
	require.NoError(t, apply(t, m, c1).Err())
	require.NoError(t, apply(t, m, c2).Err())

	rel1 := c1
	rel1.Kind = ReleaseQueueSession
	require.NoError(t, apply(t, m, rel1).Err())
	desc := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: "ad-q"})
	require.NoError(t, desc.Err())
	require.EqualValues(t, 1, desc.Queue.Consumers)

	// Releasing the last consumer auto-deletes the queue and cleans up bodies/sessions.
	rel2 := c2
	rel2.Kind = ReleaseQueueSession
	require.NoError(t, apply(t, m, rel2).Err())
	require.ErrorIs(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: "ad-q"}).Err(), ErrQueueNotFound)
	require.Zero(t, m.state.sessions)
	require.Zero(t, m.state.messages)
}

func TestAutoDeleteQueueDeletesOnLastConsumerSessionExpiry(t *testing.T) {
	m := &Machine{}
	decl := apply(t, m, QueueCommand{
		Kind:      DeclareQueue,
		Queue:     "ad-exp",
		NowUnixNS: msToNS(0),
		QueueSpec: QueueSpec{AutoDelete: true},
	})
	require.NoError(t, decl.Err())
	inc := decl.Queue.Incarnation

	require.NoError(t, apply(t, m, QueueCommand{
		Kind: PublishMessage, Queue: "ad-exp", Incarnation: inc,
		Body: []byte("m1"), NowUnixNS: msToNS(10),
	}).Err())
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: OpenQueueSession, Queue: "ad-exp", Incarnation: inc,
		Session: 1, Owner: "c1", Prefetch: 4, Consumer: true, Deadline: msToNS(1000),
	}).Err())

	// Before deadline: queue remains.
	require.Zero(t, apply(t, m, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(999)}).Count)
	require.NoError(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: "ad-exp"}).Err())

	// At deadline: consumer expires and auto-delete queue is removed.
	exp := apply(t, m, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(1000)})
	require.NoError(t, exp.Err())
	require.EqualValues(t, 1, exp.Count)
	require.ErrorIs(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: "ad-exp"}).Err(), ErrQueueNotFound)
	require.Zero(t, m.state.sessions)
	require.Zero(t, m.state.messages)
}

func TestExclusiveConsumerLockAndUnlock(t *testing.T) {
	m := &Machine{}
	decl := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: "excl-cons-q", NowUnixNS: msToNS(0)})
	require.NoError(t, decl.Err())
	inc := decl.Queue.Incarnation

	// Non-consumer session cannot set Exclusive=true.
	_, err := EncodeCommand(QueueCommand{
		Kind: OpenQueueSession, Queue: "excl-cons-q", Incarnation: inc,
		Session: 1, Owner: "getter", Prefetch: 4, Consumer: false, Exclusive: true, Deadline: msToNS(60_000),
	})
	require.ErrorIs(t, err, ErrInvalidCommand)

	// Open an exclusive consumer.
	c1 := QueueCommand{
		Kind: OpenQueueSession, Queue: "excl-cons-q", Incarnation: inc,
		Session: 1, Owner: "c1", Prefetch: 4, Consumer: true, Exclusive: true, Deadline: msToNS(60_000),
	}
	require.NoError(t, apply(t, m, c1).Err())

	// Idempotent replay succeeds; conflicting Exclusive flag on same session returns ErrSessionConflict.
	require.NoError(t, apply(t, m, c1).Err())
	conflict := c1
	conflict.Exclusive = false
	require.ErrorIs(t, apply(t, m, conflict).Err(), ErrSessionConflict)

	// Second non-exclusive consumer is refused with ErrResourceLocked.
	c2 := QueueCommand{
		Kind: OpenQueueSession, Queue: "excl-cons-q", Incarnation: inc,
		Session: 2, Owner: "c2", Prefetch: 4, Consumer: true, Exclusive: false, Deadline: msToNS(60_000),
	}
	require.ErrorIs(t, apply(t, m, c2).Err(), ErrResourceLocked)

	// Second exclusive consumer is also refused with ErrResourceLocked.
	c2Excl := c2
	c2Excl.Exclusive = true
	require.ErrorIs(t, apply(t, m, c2Excl).Err(), ErrResourceLocked)

	// Release exclusive consumer -> queue is unlocked.
	rel1 := QueueCommand{Kind: ReleaseQueueSession, Queue: "excl-cons-q", Incarnation: inc, Session: 1, Owner: "c1"}
	require.NoError(t, apply(t, m, rel1).Err())

	// Non-exclusive consumer can now open.
	require.NoError(t, apply(t, m, c2).Err())

	// Exclusive consumer cannot open while a non-exclusive consumer is active.
	c3 := QueueCommand{
		Kind: OpenQueueSession, Queue: "excl-cons-q", Incarnation: inc,
		Session: 3, Owner: "c3", Prefetch: 4, Consumer: true, Exclusive: true, Deadline: msToNS(60_000),
	}
	require.ErrorIs(t, apply(t, m, c3).Err(), ErrResourceLocked)

	// Expire c2 -> exclusive consumer c3 can now open.
	require.EqualValues(t, 1, apply(t, m, QueueCommand{Kind: ExpireSessions, Deadline: msToNS(60_000)}).Count)
	c3.Deadline = msToNS(120_000)
	require.NoError(t, apply(t, m, c3).Err())
}

func TestExclusiveQueueOwnerLock(t *testing.T) {
	m := &Machine{}
	decl := apply(t, m, QueueCommand{
		Kind:      DeclareQueue,
		Queue:     "excl-q",
		Owner:     "conn-1",
		NowUnixNS: msToNS(0),
		QueueSpec: QueueSpec{Exclusive: true},
	})
	require.NoError(t, decl.Err())
	inc := decl.Queue.Incarnation

	// Owner can redeclare, describe, publish, purge, open consumer.
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: DeclareQueue, Queue: "excl-q", Owner: "conn-1", QueueSpec: QueueSpec{Exclusive: true},
	}).Err())
	require.NoError(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: "excl-q", Owner: "conn-1"}).Err())
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: PublishMessage, Queue: "excl-q", Incarnation: inc, Body: []byte("msg"),
	}).Err())

	// Different non-empty owner is refused on redeclare, describe, purge, delete, and session open.
	require.ErrorIs(t, apply(t, m, QueueCommand{
		Kind: DeclareQueue, Queue: "excl-q", Owner: "conn-2", QueueSpec: QueueSpec{Exclusive: true},
	}).Err(), ErrResourceLocked)
	require.ErrorIs(t, apply(t, m, QueueCommand{
		Kind: DescribeQueue, Queue: "excl-q", Owner: "conn-2",
	}).Err(), ErrResourceLocked)
	require.ErrorIs(t, apply(t, m, QueueCommand{
		Kind: PurgeQueue, Queue: "excl-q", Incarnation: inc, Owner: "conn-2",
	}).Err(), ErrResourceLocked)
	require.ErrorIs(t, apply(t, m, QueueCommand{
		Kind: DeleteQueue, Queue: "excl-q", Incarnation: inc, Owner: "conn-2",
	}).Err(), ErrResourceLocked)
	require.ErrorIs(t, apply(t, m, QueueCommand{
		Kind: OpenQueueSession, Queue: "excl-q", Incarnation: inc,
		Session: 1, Owner: "conn-2", Prefetch: 4, Consumer: true, Deadline: msToNS(60_000),
	}).Err(), ErrResourceLocked)

	// Owner can open consumer, purge, and delete.
	openOwner := QueueCommand{
		Kind: OpenQueueSession, Queue: "excl-q", Incarnation: inc,
		Session: 1, Owner: "conn-1", Prefetch: 4, Consumer: true, Deadline: msToNS(60_000),
	}
	require.NoError(t, apply(t, m, openOwner).Err())
	purged := apply(t, m, QueueCommand{Kind: PurgeQueue, Queue: "excl-q", Incarnation: inc, Owner: "conn-1"})
	require.NoError(t, purged.Err())
	require.EqualValues(t, 1, purged.Count)

	// Empty owner (internal/admin) can describe.
	require.NoError(t, apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: "excl-q"}).Err())

	// Owner deletes queue; conn-2 can then declare a new exclusive queue with the same name.
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: DeleteQueue, Queue: "excl-q", Incarnation: inc, Owner: "conn-1",
	}).Err())
	redecl := apply(t, m, QueueCommand{
		Kind: DeclareQueue, Queue: "excl-q", Owner: "conn-2", QueueSpec: QueueSpec{Exclusive: true},
	})
	require.NoError(t, redecl.Err())
	require.NotEqual(t, inc, redecl.Queue.Incarnation)
}

func TestLifecycleSnapshotRoundTripAndValidation(t *testing.T) {
	m := &Machine{}
	ad := apply(t, m, QueueCommand{
		Kind: DeclareQueue, Queue: "ad-snap", QueueSpec: QueueSpec{AutoDelete: true}, NowUnixNS: msToNS(0),
	})
	require.NoError(t, ad.Err())
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: OpenQueueSession, Queue: "ad-snap", Incarnation: ad.Queue.Incarnation,
		Session: 1, Owner: "ad-c1", Prefetch: 4, Consumer: true, Deadline: msToNS(60_000),
	}).Err())

	ex := apply(t, m, QueueCommand{
		Kind: DeclareQueue, Queue: "ex-snap", Owner: "conn-A", QueueSpec: QueueSpec{Exclusive: true}, NowUnixNS: msToNS(0),
	})
	require.NoError(t, ex.Err())
	require.NoError(t, apply(t, m, QueueCommand{
		Kind: OpenQueueSession, Queue: "ex-snap", Incarnation: ex.Queue.Incarnation,
		Session: 1, Owner: "conn-A", Prefetch: 4, Consumer: true, Exclusive: true, Deadline: msToNS(60_000),
	}).Err())

	// Snapshot round-trip is deterministic and preserves HadConsumer, ExclusiveOwner, Exclusive.
	snap := mustSnapshot(t, m)
	restored := &Machine{}
	require.NoError(t, restored.Restore(snap))
	require.Equal(t, snap, mustSnapshot(t, restored))

	// Restored exclusive queue still enforces owner lock.
	require.ErrorIs(t, apply(t, restored, QueueCommand{
		Kind: DeleteQueue, Queue: "ex-snap", Incarnation: ex.Queue.Incarnation, Owner: "conn-B",
	}).Err(), ErrResourceLocked)

	// Restored exclusive consumer still locks against another consumer even from conn-A.
	require.ErrorIs(t, apply(t, restored, QueueCommand{
		Kind: OpenQueueSession, Queue: "ex-snap", Incarnation: ex.Queue.Incarnation,
		Session: 2, Owner: "conn-A", Prefetch: 4, Consumer: true, Deadline: msToNS(60_000),
	}).Err(), ErrResourceLocked)

	// Restored auto-delete queue deletes when its restored consumer releases.
	require.NoError(t, apply(t, restored, QueueCommand{
		Kind: ReleaseQueueSession, Queue: "ad-snap", Incarnation: ad.Queue.Incarnation,
		Session: 1, Owner: "ad-c1",
	}).Err())
	require.ErrorIs(t, apply(t, restored, QueueCommand{Kind: DescribeQueue, Queue: "ad-snap"}).Err(), ErrQueueNotFound)

	// Validation rejects invalid snapshot states.
	t.Run("rejects exclusive owner on non-exclusive queue", func(t *testing.T) {
		bad := &machineState{
			LastQueue: 1,
			Queues: map[string]*queueState{
				"q": {ID: 1, Spec: QueueSpec{Exclusive: false}, exclusiveOwner: "conn-1"},
			},
		}
		require.Error(t, bad.validate())
	})
	t.Run("rejects exclusive non-consumer session", func(t *testing.T) {
		bad := &machineState{
			LastQueue: 1,
			Queues: map[string]*queueState{
				"q": {
					ID: 1, LastSession: 1,
					Sessions: map[SessionID]*sessionState{
						1: {Owner: "g", Prefetch: 1, Consumer: false, Exclusive: true, Deadline: 100},
					},
				},
			},
		}
		require.Error(t, bad.validate())
	})
	t.Run("rejects exclusive consumer alongside another consumer", func(t *testing.T) {
		bad := &machineState{
			LastQueue: 1,
			Queues: map[string]*queueState{
				"q": {
					ID: 1, LastSession: 2,
					Sessions: map[SessionID]*sessionState{
						1: {Owner: "c1", Prefetch: 1, Consumer: true, Exclusive: true, Deadline: 100},
						2: {Owner: "c2", Prefetch: 1, Consumer: true, Exclusive: false, Deadline: 100},
					},
				},
			},
		}
		require.Error(t, bad.validate())
	})
}
