package server

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// sentCommand is a dead-letter copy or borrowed-publish command that reached a
// destination, refused or not.
type sentCommand struct {
	kind   clusterqueue.QueueCommandKind
	queue  string
	source uint64
	move   uint64
	raw    []byte
}

// copyKeyRig is a lendFixture whose destination commands are recorded, and
// whose copies can be applied with their reply lost. The custodian (shard 1)
// and the destination (shards 2 and 3) can run different machine versions.
type copyKeyRig struct {
	*lendFixture
	cmu  sync.Mutex
	lose int
	sent []sentCommand
}

func newCopyKeyRig(t *testing.T, options lendOptions, sourceVersion uint8, bodies [][]byte) (*ClusterBroker, *copyKeyRig) {
	t.Helper()
	_, f := newLendRig(t, options, bodies)
	r := &copyKeyRig{lendFixture: f}
	if sourceVersion != 0 {
		r.upgrade(t, f.s, sourceVersion)
	}
	return NewClusterBroker(r), r
}

func (r *copyKeyRig) upgrade(t *testing.T, m *deadLetterWorkerFixture, version uint8) {
	t.Helper()
	command, err := clusterqueue.EncodeUpgradeMachine(version)
	require.NoError(t, err)
	_, err = m.Submit(t.Context(), "", command)
	require.NoError(t, err)
}

func (r *copyKeyRig) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil {
		return r.lendFixture.Submit(ctx, key, data)
	}
	switch command.Kind {
	case clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch, clusterqueue.PublishBorrowedDeadLetters:
		sent := sentCommand{kind: command.Kind, queue: command.Queue, move: command.DeadLetterMove, raw: bytes.Clone(data)}
		if command.CommandDedup != nil {
			sent.source = command.CopySource
		}
		r.cmu.Lock()
		r.sent = append(r.sent, sent)
		lose := command.Kind != clusterqueue.PublishBorrowedDeadLetters && r.lose > 0
		if lose {
			r.lose--
		}
		r.cmu.Unlock()
		if lose {
			if _, err := r.lendFixture.Submit(ctx, key, data); err != nil {
				return nil, err
			}
			return nil, errors.New("copy applied but its reply was lost")
		}
	}
	return r.lendFixture.Submit(ctx, key, data)
}

// SubmitShard lets the release worker reach the custodian.
func (r *copyKeyRig) SubmitShard(ctx context.Context, shard uint64, data []byte) ([]byte, error) {
	return r.machine(shard).SubmitLocalWork(ctx, shard, data)
}

func (r *copyKeyRig) loseNextCopies(n int) {
	r.cmu.Lock()
	defer r.cmu.Unlock()
	r.lose = n
}

// commands lists the recorded commands of the given kinds, oldest first.
func (r *copyKeyRig) commands(kinds ...clusterqueue.QueueCommandKind) []sentCommand {
	r.cmu.Lock()
	defer r.cmu.Unlock()
	var out []sentCommand
	for _, sent := range r.sent {
		for _, kind := range kinds {
			if sent.kind == kind {
				out = append(out, sent)
			}
		}
	}
	return out
}

func (r *copyKeyRig) copies() []sentCommand {
	return r.commands(clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch)
}

// keyed counts the copies sent to queue ("" for any queue) that name a source.
func (r *copyKeyRig) keyed(queue string) (keyed, untagged int) {
	for _, sent := range r.copies() {
		if queue != "" && sent.queue != queue {
			continue
		}
		if sent.source != 0 {
			keyed++
		} else {
			untagged++
		}
	}
	return keyed, untagged
}

func (r *copyKeyRig) advance(t *testing.T, b *ClusterBroker, cursor deadLetterCursor) (deadLetterCursor, bool) {
	t.Helper()
	return b.advanceClusterDeadLetter(t.Context(), r, lendCustodian, cursor)
}

// settle runs rounds until the custodian has nothing pending.
func (r *copyKeyRig) settle(t *testing.T, b *ClusterBroker, cursor deadLetterCursor, rounds int) deadLetterCursor {
	t.Helper()
	for range rounds {
		if !r.pending(r.s) && len(cursor.receipts) == 0 {
			return cursor
		}
		cursor, _ = r.advance(t, b, cursor)
	}
	require.False(t, r.pending(r.s), "the worker should finish within %d rounds", rounds)
	return cursor
}

// releaseAll runs the borrower shard's release worker until its outbox is empty.
func (r *copyKeyRig) releaseAll(t *testing.T, b *ClusterBroker) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	b.runClusterBorrowReleaseShard(ctx, r, lendBorrower)
	require.NoError(t, ctx.Err(), "the release worker should empty the outbox")
}

// rejectMessages publishes one message per body to queue and rejects each
// without requeue.
func rejectMessages(t *testing.T, b *ClusterBroker, queue string, bodies [][]byte) {
	t.Helper()
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	for _, body := range bodies {
		require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: body, MessageID: "m"}))
		_, tag, _, err := b.GetMessageForGetOwned(queue, false, "reader")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))
	}
}

func TestDeadLetterCopyKeyUncertainCopyResentStoresOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
		kind  clusterqueue.QueueCommandKind
	}{
		{"single", 1, clusterqueue.PublishDeadLetter},
		{"batch", 4, clusterqueue.PublishDeadLetterBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bodies := refBodies(tc.count, 4<<10)
			b, r := newCopyKeyRig(t, lendOptions{version: clusterqueue.MachineVersionPublishDedup}, 0, bodies)
			ids := r.deadLetterIDs(t, r.s)
			require.Len(t, ids, tc.count)

			r.loseNextCopies(1)
			cursor, _ := r.advance(t, b, deadLetterCursor{})
			require.Empty(t, cursor.receipts, "the lost reply leaves the copy unacknowledged")
			require.EqualValues(t, tc.count, readyOf(t, b, lendDLQ), "the first copy landed")
			require.True(t, r.pending(r.s))

			r.settle(t, b, cursor, 6)
			require.EqualValues(t, tc.count, readyOf(t, b, lendDLQ), "the resent copy stored nothing more")
			copies := r.copies()
			require.GreaterOrEqual(t, len(copies), 2, "the copy was resent")
			for _, sent := range copies {
				require.Equal(t, tc.kind, sent.kind)
				require.EqualValues(t, lendCustodian, sent.source, "the copy names the source shard")
				require.Equal(t, lendDLQ, sent.queue)
			}
			if tc.count == 1 {
				require.Equal(t, ids[0], copies[0].move, "the move slot is the source dead letter ID")
			}
			require.Zero(t, b.DeadLetterCopyFallbacks())
			require.ElementsMatch(t, bodies, consume(t, b, lendDLQ, tc.count))
			require.Zero(t, readyOf(t, b, lendDLQ))
		})
	}
}

func TestDeadLetterCopyKeyBelowVersion4StaysUntagged(t *testing.T) {
	// A custodian below version 4 doesn't advertise copy keys, so nothing is
	// tagged even though the destination could take it.
	bodies := refBodies(3, 4<<10)
	b, r := newCopyKeyRig(t, lendOptions{version: clusterqueue.MachineVersionCrossLend}, 0, bodies)
	r.settle(t, b, deadLetterCursor{}, 6)
	keyed, untagged := r.keyed("")
	require.Zero(t, keyed)
	require.Positive(t, untagged)
	require.EqualValues(t, len(bodies), readyOf(t, b, lendDLQ))
	require.Zero(t, b.DeadLetterCopyFallbacks())
}

func TestDeadLetterCopyKeyV3DestinationRefusesOnceThenUntagged(t *testing.T) {
	bodies := refBodies(4, 4<<10)
	b, r := newCopyKeyRig(t, lendOptions{version: clusterqueue.MachineVersionCrossLend}, clusterqueue.MachineVersionPublishDedup, bodies)

	before := time.Now()
	cursor, _ := r.advance(t, b, deadLetterCursor{})
	keyed, untagged := r.keyed("")
	require.Equal(t, 1, keyed, "one keyed copy, refused as a whole command")
	require.Zero(t, untagged)
	require.EqualValues(t, 1, b.DeadLetterCopyFallbacks())
	require.Zero(t, readyOf(t, b, lendDLQ), "a V3 destination stored nothing from it")
	until := cursor.copyKeySkipUntil[lendDLQ]
	require.WithinDuration(t, before.Add(clusterDeadLetterCopyKeySkip), until, time.Second, "the hold is 5 s")
	require.True(t, cursor.copyKeysSkipped(lendDLQ, time.Now()))

	r.settle(t, b, cursor, 6)
	keyed, untagged = r.keyed("")
	require.Equal(t, 1, keyed, "no further keyed copy inside the window")
	require.Positive(t, untagged)
	require.EqualValues(t, 1, b.DeadLetterCopyFallbacks(), "later copies aren't fallbacks")
	require.EqualValues(t, len(bodies), readyOf(t, b, lendDLQ), "the untagged copies were stored, once each")
	require.ElementsMatch(t, bodies, consume(t, b, lendDLQ, len(bodies)))
}

func TestDeadLetterCopyKeySkipWindowExpires(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name      string
		until     time.Time
		wantKeyed bool
	}{
		{"inside the window", now.Add(time.Minute), false},
		{"after the window", now.Add(-time.Second), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, r := newCopyKeyRig(t, lendOptions{version: clusterqueue.MachineVersionPublishDedup}, 0, refBodies(2, 4<<10))
			cursor := deadLetterCursor{copyKeySkipUntil: map[string]time.Time{lendDLQ: tc.until}}
			cursor = r.settle(t, b, cursor, 6)
			keyed, untagged := r.keyed(lendDLQ)
			require.Equal(t, tc.wantKeyed, keyed != 0)
			require.Equal(t, !tc.wantKeyed, untagged != 0)
			require.EqualValues(t, 2, readyOf(t, b, lendDLQ))
			_, held := cursor.copyKeySkipUntil[lendDLQ]
			require.Equal(t, !tc.wantKeyed, held, "an expired hold is forgotten")
		})
	}
}

func TestDeadLetterCopyKeyHoldIsPerDestinationQueue(t *testing.T) {
	// At version 4 a copy to a non-durable queue is refused as a whole
	// command too. That must not turn keys off for a durable queue on the same
	// shard.
	const exchange = "fanout-x"
	b, r := newCopyKeyRig(t, lendOptions{version: clusterqueue.MachineVersionPublishDedup, exchange: exchange}, 0, refBodies(1, 4<<10))
	const volatile = "dlqn"
	_, err := b.DeclareQueue(volatile, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.BindQueue(volatile, exchange, "k", nil))
	require.Equal(t, r.WorkShard(volatile), r.WorkShard(lendDLQ), "both queues live on one shard")

	// A round sends each dead letter to one of its destinations, so the
	// volatile queue's turn comes in a later round.
	var cursor deadLetterCursor
	for range 6 {
		cursor, _ = r.advance(t, b, cursor)
		if b.DeadLetterCopyFallbacks() != 0 {
			break
		}
	}
	require.EqualValues(t, 1, readyOf(t, b, lendDLQ), "the durable queue took its copy")
	require.EqualValues(t, 1, b.DeadLetterCopyFallbacks(), "only the non-durable queue was refused")
	require.False(t, cursor.copyKeysSkipped(lendDLQ, time.Now()))
	require.True(t, cursor.copyKeysSkipped(volatile, time.Now()))

	// A second message dead-letters while the volatile queue is held: the
	// durable queue is still sent a keyed copy, the held one an untagged copy.
	keyedBefore, _ := r.keyed(lendDLQ)
	_, untaggedBefore := r.keyed(volatile)
	rejectMessages(t, b, lendSource, refBodies(1, 4<<10))
	for range 8 {
		cursor, _ = r.advance(t, b, cursor)
		keyedAfter, _ := r.keyed(lendDLQ)
		_, untaggedAfter := r.keyed(volatile)
		if keyedAfter > keyedBefore && untaggedAfter > untaggedBefore {
			break
		}
	}
	keyedAfter, _ := r.keyed(lendDLQ)
	_, untaggedAfter := r.keyed(volatile)
	require.Greater(t, keyedAfter, keyedBefore, "the durable queue still gets keyed copies")
	require.Greater(t, untaggedAfter, untaggedBefore, "the held queue gets untagged copies")
	require.EqualValues(t, 2, readyOf(t, b, lendDLQ))
	require.EqualValues(t, 1, b.DeadLetterCopyFallbacks(), "held copies are not counted again")
}

func TestDeadLetterCopyKeySameShardMovesAndRefMovesAreUnchanged(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionPublishDedup)
	stageRefSource(t, b, "source", "destination", refBodies(6, 4<<10))

	// The first round's copy is refused for pressure, so the page goes by
	// reference (kind 25). A fresh source then moves with plain kind 22.
	f.setErrors(clusterraft.ErrQuotaPressure, nil)
	cursor, _ := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.Positive(t, f.count(clusterqueue.MoveDeadLetterRefs))
	f.setErrors(nil, nil)
	rejectMessages(t, b, "source", refBodies(3, 4<<10))
	for range 6 {
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	}
	require.False(t, f.pending())

	f.mu.Lock()
	defer f.mu.Unlock()
	copies := 0
	for _, data := range f.committed {
		require.NotContains(t, string(data), `"CopyOf"`)
		command, err := clusterqueue.DecodeCommand(data)
		require.NoError(t, err)
		switch command.Kind {
		case clusterqueue.PublishDeadLetter:
			copies++
			require.NotZero(t, command.DeadLetterMove, "a same-shard move names its local dead letter")
			require.Nil(t, command.CommandDedup)
		case clusterqueue.PublishDeadLetterBatch:
			copies++
			require.Nil(t, command.CommandDedup)
		}
	}
	require.Positive(t, copies, "same-shard copies were sent")
}

func TestDeadLetterCopyThenLendUnderPressureStoresOnce(t *testing.T) {
	const count = 3
	bodies := refBodies(count, 4<<10)
	b, r := newCopyKeyRig(t, lendOptions{version: clusterqueue.MachineVersionPublishDedup}, 0, bodies)
	ids := r.deadLetterIDs(t, r.s)

	// Round 1: the copy lands, its reply is lost.
	r.loseNextCopies(1)
	cursor, _ := r.advance(t, b, deadLetterCursor{})
	require.EqualValues(t, count, readyOf(t, b, lendDLQ))
	require.Empty(t, cursor.receipts)

	// Round 2: the resent copy is refused for pressure, which opens the window.
	r.setCopyErr(refuseWith(clusterraft.ErrQuotaPressure))
	cursor, _ = r.advance(t, b, cursor)
	require.True(t, cursor.lending(lendBorrower, time.Now()), "pressure arms the lend window")
	r.setCopyErr(nil)
	require.Zero(t, len(r.commands(clusterqueue.PublishBorrowedDeadLetters)))

	// Next rounds: the lend finds the copy key and queues a zero-byte release.
	cursor = r.settleAfterLend(t, b, cursor)
	require.NotEmpty(t, r.commands(clusterqueue.PublishBorrowedDeadLetters), "the dead letters were lent")
	for _, sent := range r.commands(clusterqueue.PublishBorrowedDeadLetters) {
		require.NotContains(t, string(sent.raw), `"CopyOf"`, "kind 26 bytes are unchanged")
	}
	require.EqualValues(t, count, readyOf(t, b, lendDLQ), "the lend stored no second copy")
	require.True(t, r.d.machine.queues.HasBorrowReleases(), "a zero-byte release is waiting")

	// The release worker frees the custodian's entry.
	r.releaseAll(t, b)
	require.False(t, r.pending(r.s), "the custodian freed the entries")
	require.False(t, r.d.machine.queues.HasBorrowReleases())
	for _, id := range ids {
		require.False(t, r.lentAt(t, id, lendDLQ), "nothing is lent any more")
	}
	require.EqualValues(t, count, readyOf(t, b, lendDLQ))
	require.ElementsMatch(t, bodies, consume(t, b, lendDLQ, count))
	require.Zero(t, readyOf(t, b, lendDLQ))
	_ = cursor
}

// settleAfterLend runs rounds until the custodian's dead letters are all
// settled with the destination, which for a lend leaves them lent until the
// release worker runs.
func (r *copyKeyRig) settleAfterLend(t *testing.T, b *ClusterBroker, cursor deadLetterCursor) deadLetterCursor {
	t.Helper()
	for range 8 {
		cursor, _ = r.advance(t, b, cursor)
		if r.d.machine.queues.HasBorrowReleases() && len(cursor.receipts) == 0 {
			return cursor
		}
	}
	require.Fail(t, "the lend should queue its release")
	return cursor
}

// A shard below version 4 has no copy keys, so every copy to or from it goes
// untagged and a resend stores a second copy. A new cluster's shards must
// therefore start at version 4, not wait for their first leader to upgrade
// them. The node is reopened without an upgrade command, so the version can
// only come from the shards' durable state.
func TestFreshLocalClusterShardsStartWithCopyKeys(t *testing.T) {
	upgrade, err := clusterqueue.EncodeUpgradeMachine(clusterqueue.MachineVersionPublishDedup)
	require.NoError(t, err)
	caches := clusterqueue.NewShardedHotPayloadCache()
	for _, tc := range []struct {
		name        string
		process     bool
		assignments bool
		machine     func(uint64) clusterraft.Machine
	}{
		{"memory", false, false, func(uint64) clusterraft.Machine { return NewClusterMachine() }},
		{"process", true, false, func(uint64) clusterraft.Machine { return NewClusterMachine() }},
		{"process-hot-payloads", true, false, func(id uint64) clusterraft.Machine { return NewClusterHotPayloadMachine(caches.ForShard(id)) }},
		{"assignments", true, true, func(id uint64) clusterraft.Machine { return NewClusterHotPayloadAssignmentMachine(caches.ForShard(id)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := cluster.Config{Directory: t.TempDir(), Shards: 3, ProcessDurability: tc.process, UpgradeCommand: upgrade,
				ExperimentalAssignments: tc.assignments, NewMachine: tc.machine}
			node, err := cluster.OpenLocal(cfg)
			require.NoError(t, err)
			require.NoError(t, node.Close())

			cfg.UpgradeCommand = nil
			node, err = cluster.OpenLocal(cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = node.Close() })
			for shard := uint64(1); shard <= cfg.Shards; shard++ {
				var wire []byte
				require.Eventually(t, func() bool {
					// The read waits for the shard's leader.
					wire, err = node.ReadLocalWork(t.Context(), shard, func(m clusterraft.Machine) (func() ([]byte, error), int, error) {
						encode, size, _ := m.(*ClusterMachine).queues.CaptureDeadLetterPage(0, 0)
						return encode, size, nil
					})
					return err == nil
				}, 10*time.Second, 10*time.Millisecond)
				page, err := clusterqueue.DecodeDeadLetterPage(wire)
				require.NoError(t, err)
				require.True(t, page.CopyKeys, "shard %d starts at version 4", shard)
			}
		})
	}
}
