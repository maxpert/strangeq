package server

import (
	"bytes"
	"context"
	"errors"
	"hash/crc32"
	"maps"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

const borrowedDLQ = "dlq"

// borrowerFixture is the destination shard D. Its shard reads go to the
// custodian machine S, and tests can fail, corrupt or observe each read.
type borrowerFixture struct {
	deadLetterWorkerFixture
	custodian *deadLetterWorkerFixture

	qmu    sync.Mutex
	calls  int
	fail   func(call int) error
	mangle bool
	onRead func()
	// stall makes a read wait for its context or 6 s, as a route retrying
	// through a custodian outage does, and then fail.
	stall bool
	// failAck loses every ack before it reaches the machine.
	failAck bool

	// local is this node's own replica of the custodian shard. Nil means the
	// node has none, so local reads fail with ErrUnavailable.
	local       *deadLetterWorkerFixture
	localFail   error
	localMangle bool
	localCalls  int
	// queried keeps every request that reached QueryShard.
	queried [][]byte
	// held, when set, holds each fenced read longer than any deadline its
	// caller sets. A caller without one waits until release is closed.
	held    bool
	release chan struct{}
	// notLeader fails every page read as a shard that lost the lead.
	notLeader bool
}

func (f *borrowerFixture) ReadLocalWork(ctx context.Context, shard uint64, capture func(clusterraft.Machine) (func() ([]byte, error), int, error)) ([]byte, error) {
	f.qmu.Lock()
	notLeader := f.notLeader
	f.qmu.Unlock()
	if notLeader {
		return nil, clusterraft.ErrNotLeader
	}
	return f.deadLetterWorkerFixture.ReadLocalWork(ctx, shard, capture)
}

func (f *borrowerFixture) setNotLeader(on bool) {
	f.qmu.Lock()
	defer f.qmu.Unlock()
	f.notLeader = on
}

func (f *borrowerFixture) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	f.qmu.Lock()
	failAck := f.failAck
	f.qmu.Unlock()
	if failAck {
		if command, err := clusterqueue.DecodeCommand(data); err == nil && command.Kind == clusterqueue.AckMessage {
			return nil, errors.New("ack lost")
		}
	}
	return f.deadLetterWorkerFixture.Submit(ctx, key, data)
}

func (f *borrowerFixture) setFailAck(on bool) {
	f.qmu.Lock()
	defer f.qmu.Unlock()
	f.failAck = on
}

func (f *borrowerFixture) QueryShard(ctx context.Context, id uint64, data []byte) ([]byte, error) {
	f.qmu.Lock()
	f.calls++
	f.queried = append(f.queried, bytes.Clone(data))
	call, fail, mangle, onRead, stall, held := f.calls, f.fail, f.mangle, f.onRead, f.stall, f.held
	f.qmu.Unlock()
	if held {
		if _, bounded := ctx.Deadline(); bounded {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		select {
		case <-f.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if stall {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(6 * time.Second):
			return nil, errors.New("no leader")
		}
	}
	if onRead != nil {
		onRead()
	}
	if fail != nil {
		if err := fail(call); err != nil {
			return nil, err
		}
	}
	if id != 1 {
		return nil, errors.New("unknown custodian shard")
	}
	f.custodian.localClusterMachine.mu.Lock()
	defer f.custodian.localClusterMachine.mu.Unlock()
	capture, _, err := f.custodian.machine.CaptureBorrowedBodies(data)
	if err != nil {
		return nil, err
	}
	frame, err := capture()
	if err == nil && mangle {
		frame = bytes.Clone(frame)
		frame[len(frame)-1] ^= 0xff
	}
	return frame, err
}

// ReadBorrowedBodiesLocal reads the replica without a fence, so it can serve
// less than the custodian leader holds.
func (f *borrowerFixture) ReadBorrowedBodiesLocal(_ context.Context, id uint64, data []byte) ([]byte, error) {
	f.qmu.Lock()
	f.localCalls++
	replica, fail, mangle := f.local, f.localFail, f.localMangle
	f.qmu.Unlock()
	if replica == nil {
		return nil, cluster.ErrUnavailable
	}
	if fail != nil {
		return nil, fail
	}
	if id != 1 {
		return nil, errors.New("unknown custodian shard")
	}
	replica.localClusterMachine.mu.Lock()
	defer replica.localClusterMachine.mu.Unlock()
	capture, _, err := replica.machine.CaptureBorrowedBodies(data)
	if err != nil {
		return nil, err
	}
	frame, err := capture()
	if err == nil && mangle {
		frame = bytes.Clone(frame)
		frame[len(frame)-1] ^= 0xff
	}
	return frame, err
}

func (f *borrowerFixture) setLocal(replica *deadLetterWorkerFixture, fail error, mangle bool) {
	f.qmu.Lock()
	defer f.qmu.Unlock()
	f.local, f.localFail, f.localMangle = replica, fail, mangle
}

func (f *borrowerFixture) localReadCalls() int {
	f.qmu.Lock()
	defer f.qmu.Unlock()
	return f.localCalls
}

func (f *borrowerFixture) setFail(fail func(int) error) {
	f.qmu.Lock()
	defer f.qmu.Unlock()
	f.fail = fail
}

func (f *borrowerFixture) setStall(on bool) {
	f.qmu.Lock()
	defer f.qmu.Unlock()
	f.stall = on
}

func (f *borrowerFixture) setMangle(on bool) {
	f.qmu.Lock()
	defer f.qmu.Unlock()
	f.mangle = on
}

func (f *borrowerFixture) readCalls() int {
	f.qmu.Lock()
	defer f.qmu.Unlock()
	return f.calls
}

func (f *borrowerFixture) hasReleases() bool {
	f.localClusterMachine.mu.Lock()
	defer f.localClusterMachine.mu.Unlock()
	return f.machine.queues.HasBorrowReleases()
}

func (f *borrowerFixture) pending() bool {
	f.localClusterMachine.mu.Lock()
	defer f.localClusterMachine.mu.Unlock()
	return f.machine.queues.HasDeadLetters()
}

type packMode int

const (
	packRaw packMode = iota
	packLarge
	packSmall
)

// borrowRig has dead letters at the custodian, lent to the DLQ, plus the
// borrowed envelope and the copy path's message for each.
type borrowRig struct {
	t    *testing.T
	sf   *deadLetterWorkerFixture
	sb   *ClusterBroker
	df   *borrowerFixture
	db   *ClusterBroker
	envs [][]byte
	want []*protocol.Message
	// header is the borrowed message's header for entry i.
	headers [][]byte
	stored  [][]byte
	ids     []uint64
	orphans uint64
}

var borrowedCastagnoli = crc32.MakeTable(crc32.Castagnoli)

// newBorrowRig lends count dead letters of size bytes. dlqPolicy gives the DLQ
// a dead-letter policy into "target2", for tests that dead-letter onward.
func newBorrowRig(t *testing.T, count, size int, mode packMode, dlqPolicy bool) *borrowRig {
	t.Helper()
	return newBorrowRigMachine(t, count, size, mode, dlqPolicy, false)
}

// newBorrowRigMachine is newBorrowRig with a destination machine that accepts
// assignment frames when assignments is set.
func newBorrowRigMachine(t *testing.T, count, size int, mode packMode, dlqPolicy, assignments bool) *borrowRig {
	t.Helper()
	sf := &deadLetterWorkerFixture{}
	sb := NewClusterBroker(sf)
	df := &borrowerFixture{custodian: sf}
	if assignments {
		df.machine = *NewClusterMachine()
	}
	db := NewClusterBroker(df)
	for _, b := range []*ClusterBroker{sb, db} {
		b.compressBodies, b.compressSmallBodies = mode != packRaw, mode == packSmall
	}
	r := &borrowRig{t: t, sf: sf, sb: sb, df: df, db: db}

	bodies := make([][]byte, count)
	for i := range bodies {
		bodies[i] = bytes.Repeat([]byte{byte('a' + i%26), byte('0' + i%10)}, size/2)
	}
	stageRefSource(t, sb, "source", "target", bodies)
	var entries []clusterqueue.DeadLetterPageEntry
	var after, through uint64
	for len(entries) < count {
		sf.localClusterMachine.mu.Lock()
		encode, _, _ := sf.machine.queues.CaptureDeadLetterPage(after, through)
		wire, err := encode()
		sf.localClusterMachine.mu.Unlock()
		require.NoError(t, err)
		page, err := clusterqueue.DecodeDeadLetterPage(wire)
		require.NoError(t, err)
		require.NotEmpty(t, page.Entries)
		for _, entry := range page.Entries {
			entry.Body = bytes.Clone(entry.Body)
			entries = append(entries, entry)
		}
		after, through = page.Entries[len(page.Entries)-1].ID, page.Through
	}
	require.Len(t, entries, count)

	plans := make([]clusterqueue.DeadLetterUpdate, count)
	lends := make([]clusterqueue.DeadLetterUpdate, count)
	for i, entry := range entries {
		plans[i] = clusterqueue.DeadLetterUpdate{ID: entry.ID, Plan: []string{borrowedDLQ}}
		lends[i] = clusterqueue.DeadLetterUpdate{ID: entry.ID, Lend: borrowedDLQ}
	}
	for _, updates := range [][]clusterqueue.DeadLetterUpdate{plans, lends} {
		applied := submitClusterDeadLetterUpdates(t.Context(), sf, 1, updates)
		require.EqualValues(t, uint64(1)<<count-1, applied, "every update applied")
	}

	policy := map[string]interface{}(nil)
	if dlqPolicy {
		policy = refPolicy("target2")
		_, err := db.DeclareQueue("target2", true, false, false, nil)
		require.NoError(t, err)
	}
	_, err := db.DeclareQueue(borrowedDLQ, true, false, false, policy)
	require.NoError(t, err)

	for _, entry := range entries {
		header, want := deadLetterCopy(t, db, entry)
		r.want = append(r.want, want)
		r.headers = append(r.headers, header)
		r.stored = append(r.stored, entry.Body)
		r.ids = append(r.ids, entry.ID)
		r.envs = append(r.envs, r.envelope(header, entry.ID, entry.Body))
	}
	return r
}

// deadLetterCopy is what the worker's copy path would publish for entry: the
// new header, and the message a consumer of the copy receives.
func deadLetterCopy(t *testing.T, db *ClusterBroker, entry clusterqueue.DeadLetterPageEntry) ([]byte, *protocol.Message) {
	t.Helper()
	message, err := decodeStoredClusterMessage(entry.Body, entry.Packed)
	require.NoError(t, err)
	deadLettered := broker.MakeDeadLetter(&broker.QueuePolicy{
		DeadLetterExchange: entry.Policy.Exchange, DeadLetterRoutingKey: entry.Policy.RoutingKey,
		HasDeadLetterRoutingKey: entry.Policy.HasRoutingKey,
	}, entry.Source, message, broker.DeadLetterRejected, time.Unix(0, entry.Rejected))
	deadLettered.DeliveryMode = 2
	header, err := encodeClusterMessageHeader(deadLettered)
	require.NoError(t, err)
	record := db.publishRecord(header, deadLettered.Body)
	copied := append(bytes.Clone(record.Prefix), record.Body...)
	want, err := decodeStoredClusterMessage(copied, record.Packed)
	require.NoError(t, err)
	return header, want
}

func (r *borrowRig) envelope(header []byte, id uint64, stored []byte) []byte {
	r.t.Helper()
	skip, err := clusterEnvelopeHeaderLen(stored)
	require.NoError(r.t, err)
	env, err := clusterpayload.AppendBorrowedEnvelope(nil, header, clusterpayload.BorrowRef{
		Custodian: 1, DeadLetter: id, Skip: uint32(skip), StoredSize: uint32(len(stored)),
		StoredCRC: crc32.Checksum(stored[skip:], borrowedCastagnoli), StoredKind: stored[0], Queue: borrowedDLQ,
	}, clusterBorrowedMaxStored)
	require.NoError(r.t, err)
	return env
}

// orphan is an envelope for a dead letter that the custodian doesn't have.
func (r *borrowRig) orphan() []byte {
	r.orphans++
	return r.envelope(r.headers[0], 1<<40+r.orphans, r.stored[0])
}

func (r *borrowRig) publish(envs ...[]byte) {
	r.t.Helper()
	info, err := r.db.describe(r.t.Context(), borrowedDLQ)
	require.NoError(r.t, err)
	command, err := clusterqueue.EncodeBorrowedDeadLetters(borrowedDLQ, info.Incarnation, envs)
	require.NoError(r.t, err)
	reply, err := r.df.Submit(r.t.Context(), borrowedDLQ, command)
	require.NoError(r.t, err)
	result, err := clusterqueue.DecodeResponse(reply)
	require.NoError(r.t, err)
	require.NoError(r.t, result.Err())
	require.EqualValues(r.t, len(envs), result.Count)
}

func (r *borrowRig) counts() (ready, unacked uint64) {
	info, err := r.db.describe(r.t.Context(), borrowedDLQ)
	require.NoError(r.t, err)
	return info.Ready, info.Unacknowledged
}

func (r *borrowRig) consumer(prefetch uint16, noAck bool) *protocol.Consumer {
	r.t.Helper()
	consumer := &protocol.Consumer{ID: "c", PrefetchCount: prefetch, NoAck: noAck,
		Messages: make(chan *protocol.Delivery, 64), Cancel: make(chan struct{})}
	require.NoError(r.t, r.db.RegisterConsumer(borrowedDLQ, consumer.ID, consumer))
	r.t.Cleanup(func() { _ = r.db.UnregisterConsumer(consumer.ID) })
	return consumer
}

func requireSameMessage(t *testing.T, want, got *protocol.Message) {
	t.Helper()
	w := *want
	w.DeliveryTag, w.Redelivered = got.DeliveryTag, got.Redelivered
	require.Equal(t, &w, got)
}

func nextDelivery(t *testing.T, c *protocol.Consumer, wait time.Duration) *protocol.Message {
	t.Helper()
	select {
	case d := <-c.Messages:
		return d.Message
	case <-time.After(wait):
		return nil
	}
}

func TestBorrowedDeliveryEqualsCopyPath(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode packMode
		size int
		kind byte
	}{
		{"raw", packRaw, 2 << 10, clusterpayload.RawEnvelope},
		{"packed", packLarge, 64 << 10, clusterpayload.PackedEnvelope},
		{"small_packed", packSmall, 4 << 10, clusterpayload.SmallPackedEnvelope},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newBorrowRig(t, 3, tc.size, tc.mode, false)
			require.Equal(t, tc.kind, r.stored[0][0], "the custodian stores the expected class")
			r.publish(r.envs...)

			get, tag, _, err := r.db.GetMessageForGetOwned(borrowedDLQ, false, "reader")
			require.NoError(t, err)
			t.Cleanup(func() { r.db.RequeueGetDeliveries("reader") })
			requireSameMessage(t, r.want[0], get)
			require.NoError(t, r.db.AcknowledgeGetDelivery(tag))

			noAck, _, _, err := r.db.GetMessageForGetOwned(borrowedDLQ, true, "reader")
			require.NoError(t, err)
			requireSameMessage(t, r.want[1], noAck)

			c := r.consumer(10, false)
			pushed := nextDelivery(t, c, 2*time.Second)
			require.NotNil(t, pushed)
			requireSameMessage(t, r.want[2], pushed)
			require.Zero(t, r.db.BorrowedOrphans())
			require.Zero(t, r.db.borrowIntegrityFailures.Load())
		})
	}
}

func TestBorrowedOrphanIsAckedAndNextClaimed(t *testing.T) {
	r := newBorrowRig(t, 2, 1<<10, packRaw, false)
	r.publish(r.orphan(), r.orphan(), r.envs[0], r.orphan(), r.envs[1])
	t.Cleanup(func() { r.db.RequeueGetDeliveries("reader") })

	message, tag, ready, err := r.db.GetMessageForGetOwned(borrowedDLQ, false, "reader")
	require.NoError(t, err)
	require.NotNil(t, message, "the get skips the orphans instead of reporting empty")
	requireSameMessage(t, r.want[0], message)
	require.EqualValues(t, 2, ready)
	require.EqualValues(t, 2, r.db.BorrowedOrphans())

	require.NoError(t, r.db.AcknowledgeGetDelivery(tag))
	message, _, _, err = r.db.GetMessageForGetOwned(borrowedDLQ, true, "reader")
	require.NoError(t, err)
	requireSameMessage(t, r.want[1], message)
	require.EqualValues(t, 3, r.db.BorrowedOrphans())
	left, unacked := r.counts()
	require.Zero(t, left+unacked, "orphans were acked, not left behind")
}

func TestBorrowedOrphanIsNotCountedWhenItsAckFails(t *testing.T) {
	t.Run("get", func(t *testing.T) {
		r := newBorrowRig(t, 1, 1<<10, packRaw, false)
		r.publish(r.orphan())
		r.df.setFailAck(true)
		// The lost ack leaves the get session pursuing it until its connection
		// closes, as a server's teardown closes it.
		t.Cleanup(func() { r.db.RequeueGetDeliveries("reader") })
		_, _, _, err := r.db.GetMessageForGetOwned(borrowedDLQ, true, "reader")
		require.Error(t, err)
		require.Zero(t, r.db.BorrowedOrphans(), "the ack never happened")
	})
	t.Run("consumer", func(t *testing.T) {
		r := newBorrowRig(t, 2, 1<<10, packRaw, false)
		r.publish(r.orphan(), r.envs[0])
		r.df.setFailAck(true)
		c := r.consumer(10, false)
		require.Nil(t, nextDelivery(t, c, 500*time.Millisecond), "the consumer stops on the lost ack")
		require.Zero(t, r.db.BorrowedOrphans(), "the ack never happened")
	})
	t.Run("counted once the ack lands", func(t *testing.T) {
		r := newBorrowRig(t, 2, 1<<10, packRaw, false)
		r.publish(r.orphan(), r.envs[0])
		c := r.consumer(10, false)
		requireSameMessage(t, r.want[0], nextDelivery(t, c, 3*time.Second))
		require.EqualValues(t, 1, r.db.BorrowedOrphans())
	})
}

func TestBorrowedOnlyOrphansGetReportsEmpty(t *testing.T) {
	r := newBorrowRig(t, 1, 1<<10, packRaw, false)
	r.publish(r.orphan())
	message, _, _, err := r.db.GetMessageForGetOwned(borrowedDLQ, true, "reader")
	require.NoError(t, err)
	require.Nil(t, message)
	require.EqualValues(t, 1, r.db.BorrowedOrphans())
	ready, unacked := r.counts()
	require.Zero(t, ready+unacked)
}

func TestBorrowedOrphanClaimsAreBounded(t *testing.T) {
	r := newBorrowRig(t, 1, 1<<10, packRaw, false)
	for range 33 {
		r.publish(r.orphan())
	}
	message, _, _, err := r.db.GetMessageForGetOwned(borrowedDLQ, true, "reader")
	require.NoError(t, err)
	require.Nil(t, message, "32 orphans in a row end the call")
	require.EqualValues(t, clusterBorrowedOrphanClaims, r.db.BorrowedOrphans())
	ready, unacked := r.counts()
	require.EqualValues(t, 1, ready)
	require.Zero(t, unacked)
}

func TestBorrowedClaimRequeuesWhenResolveFails(t *testing.T) {
	for _, tc := range []struct {
		name   string
		break_ func(*borrowerFixture)
		fix    func(*borrowerFixture)
	}{
		{"custodian_outage",
			func(f *borrowerFixture) { f.setFail(func(int) error { return errors.New("no leader") }) },
			func(f *borrowerFixture) { f.setFail(nil) }},
		{"integrity_failure",
			func(f *borrowerFixture) { f.setMangle(true) },
			func(f *borrowerFixture) { f.setMangle(false) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newBorrowRig(t, 1, 1<<10, packRaw, false)
			plain := &protocol.Message{Body: []byte("plain")}
			require.NoError(t, r.db.PublishMessage("", borrowedDLQ, plain))
			r.publish(r.envs[0])
			session, err := r.db.openSession(t.Context(), borrowedDLQ, false, 10, false)
			require.NoError(t, err)
			t.Cleanup(func() { _ = session.release() })

			// Queue order: plain, borrowed. Take the plain one, then fail the borrowed.
			first, _, _, err := r.db.claim(t.Context(), session, true, "")
			require.NoError(t, err)
			require.Equal(t, "plain", string(first.Body))
			tc.break_(r.df)
			ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
			message, tag, _, err := r.db.claim(ctx, session, false, "")
			cancel()
			require.NoError(t, err)
			require.Nil(t, message, "a failed resolve is never delivered")
			require.Zero(t, tag)
			if tc.name == "integrity_failure" {
				require.NotZero(t, r.db.borrowIntegrityFailures.Load())
			}
			ready, unacked := r.counts()
			require.EqualValues(t, 1, ready, "the claim was requeued, not lost")
			require.Zero(t, unacked)

			tc.fix(r.df)
			message, _, _, err = r.db.claim(t.Context(), session, true, "")
			require.NoError(t, err)
			require.False(t, message.Redelivered, "no client saw it, so it is not marked redelivered (parity-register #32)")
			requireSameMessage(t, r.want[0], message)
		})
	}
}

// A message whose body can't be read goes back to its place, the head,
// unflagged since no client saw it, so the queue waits for the custodian
// instead of reordering around it, as a RabbitMQ queue without a leader
// does. Only that queue waits: another queue of the same broker keeps
// delivering, and the queue recovers once the custodian is back.
func TestBorrowedRequeueKeepsItsPlace(t *testing.T) {
	r := newBorrowRig(t, 1, 1<<10, packRaw, false)
	r.publish(r.envs[0])
	require.NoError(t, r.db.PublishMessage("", borrowedDLQ, &protocol.Message{Body: []byte("later")}))
	_, err := r.db.DeclareQueue("bystander", true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, r.db.PublishMessage("", "bystander", &protocol.Message{Body: []byte("plain")}))
	r.df.setFail(func(int) error { return errors.New("down") })
	t.Cleanup(func() { r.db.RequeueGetDeliveries("bystander") })
	session, err := r.db.openSession(t.Context(), borrowedDLQ, false, 10, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.release() })

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
	message, _, _, err := r.db.claim(ctx, session, true, "")
	cancel()
	require.NoError(t, err)
	require.Nil(t, message)
	ctx, cancel = context.WithTimeout(t.Context(), 60*time.Millisecond)
	message, _, _, err = r.db.claim(ctx, session, true, "")
	cancel()
	require.NoError(t, err)
	require.Nil(t, message, "the unreadable message is still at the head")
	plain, _, _, err := r.db.GetMessageForGetOwned("bystander", true, "bystander")
	require.NoError(t, err)
	require.Equal(t, "plain", string(plain.Body), "another queue delivers during the outage")

	r.df.setFail(nil)
	message, _, _, err = r.db.claim(t.Context(), session, true, "")
	require.NoError(t, err)
	requireSameMessage(t, r.want[0], message)
	require.False(t, message.Redelivered, "no client saw it before")
	message, _, _, err = r.db.claim(t.Context(), session, true, "")
	require.NoError(t, err)
	require.Equal(t, "later", string(message.Body))
	require.False(t, message.Redelivered)
}

func TestBorrowedNoAckResolvesBeforeAck(t *testing.T) {
	r := newBorrowRig(t, 1, 1<<10, packRaw, false)
	r.publish(r.envs[0])
	var outboxAtRead []bool
	r.df.qmu.Lock()
	r.df.onRead = func() { outboxAtRead = append(outboxAtRead, r.df.hasReleases()) }
	r.df.qmu.Unlock()

	message, _, _, err := r.db.GetMessageForGetOwned(borrowedDLQ, true, "reader")
	require.NoError(t, err)
	requireSameMessage(t, r.want[0], message)
	require.Equal(t, []bool{false}, outboxAtRead,
		"the ack queues a release for the custodian, so the read must come first")
	require.True(t, r.df.hasReleases(), "the no-ack ack then queued the release")
}

func TestBorrowedConsumerWaitsOutOutage(t *testing.T) {
	r := newBorrowRig(t, 2, 1<<10, packRaw, false)
	r.publish(r.envs...)
	r.df.setFail(func(int) error { return errors.New("no leader") })
	c := r.consumer(10, false)
	require.Nil(t, nextDelivery(t, c, 200*time.Millisecond), "nothing is delivered during the outage")
	require.Greater(t, r.df.readCalls(), 1, "the consumer keeps retrying")
	r.df.setFail(nil)
	for i := range 2 {
		message := nextDelivery(t, c, 3*time.Second)
		require.NotNil(t, message, "delivery %d after recovery", i)
		requireSameMessage(t, r.want[i], message)
	}
	require.Zero(t, r.db.BorrowedOrphans())
	ready, unacked := r.counts()
	require.Zero(t, ready)
	require.EqualValues(t, 2, unacked)
}

func TestBorrowedConsumerNeverDeliversIntegrityFailure(t *testing.T) {
	r := newBorrowRig(t, 1, 1<<10, packRaw, false)
	r.publish(r.envs[0])
	r.df.setMangle(true)
	c := r.consumer(10, false)
	require.Nil(t, nextDelivery(t, c, 300*time.Millisecond))
	require.NotZero(t, r.db.borrowIntegrityFailures.Load())
	r.df.setMangle(false)
	message := nextDelivery(t, c, 3*time.Second)
	require.NotNil(t, message)
	requireSameMessage(t, r.want[0], message)
}

func TestBorrowedConsumerAcksOrphansInsideAPage(t *testing.T) {
	r := newBorrowRig(t, 2, 1<<10, packRaw, false)
	r.publish(r.orphan(), r.envs[0], r.orphan(), r.envs[1], r.orphan())
	c := r.consumer(10, false)
	for i := range 2 {
		message := nextDelivery(t, c, 3*time.Second)
		require.NotNil(t, message)
		requireSameMessage(t, r.want[i], message)
	}
	require.Nil(t, nextDelivery(t, c, 100*time.Millisecond))
	require.EqualValues(t, 3, r.db.BorrowedOrphans())
	ready, unacked := r.counts()
	require.Zero(t, ready)
	require.EqualValues(t, 2, unacked, "only the delivered messages are outstanding")
}

func TestBorrowedConsumerNoAck(t *testing.T) {
	r := newBorrowRig(t, 2, 1<<10, packRaw, false)
	r.publish(r.orphan(), r.envs[0], r.envs[1])
	c := r.consumer(10, true)
	for i := range 2 {
		message := nextDelivery(t, c, 3*time.Second)
		require.NotNil(t, message)
		requireSameMessage(t, r.want[i], message)
	}
	require.EqualValues(t, 1, r.db.BorrowedOrphans())
	require.True(t, r.df.hasReleases())
}

func TestBorrowedServedPrefixIsNeverTreatedAsOrphans(t *testing.T) {
	r := newBorrowRig(t, 3, 1<<20-1024, packRaw, false)
	newItems := func() []clusterqueue.Delivery {
		ds := make([]clusterqueue.Delivery, len(r.envs))
		for i := range ds {
			ds[i] = clusterqueue.Delivery{Body: bytes.Clone(r.envs[i])}
		}
		return ds
	}
	t.Run("all", func(t *testing.T) {
		before := r.df.readCalls()
		ds := newItems()
		orphans, err := r.db.resolveBorrowed(t.Context(), ds)
		require.NoError(t, err)
		require.Empty(t, orphans, "the third body was never served, so it isn't missing")
		require.Equal(t, 2, r.df.readCalls()-before, "a prefix of two, then the rest")
		for i, d := range ds {
			require.Equal(t, byte(clusterpayload.RawEnvelope), d.Body[0])
			msg, err := decodeStoredClusterMessage(d.Body, d.Packed)
			require.NoError(t, err)
			requireSameMessage(t, r.want[i], msg)
		}
	})
	t.Run("head", func(t *testing.T) {
		before := r.df.readCalls()
		ds := newItems()
		orphans, err := r.db.resolveBorrowedHead(t.Context(), ds)
		require.NoError(t, err)
		require.Empty(t, orphans)
		require.Equal(t, 1, r.df.readCalls()-before, "one served-prefix read")
		require.Equal(t, byte(clusterpayload.RawEnvelope), ds[0].Body[0])
		require.Equal(t, byte(clusterpayload.RawEnvelope), ds[1].Body[0])
		require.Equal(t, byte(clusterpayload.BorrowedEnvelope), ds[2].Body[0], "the unserved item stays borrowed")
	})
	t.Run("consumer", func(t *testing.T) {
		r.publish(r.envs...)
		c := r.consumer(10, false)
		for i := range 3 {
			message := nextDelivery(t, c, 3*time.Second)
			require.NotNil(t, message)
			requireSameMessage(t, r.want[i], message)
		}
		require.Zero(t, r.db.BorrowedOrphans())
	})
}

func TestBorrowedOrphanInsideServedPrefixOnly(t *testing.T) {
	r := newBorrowRig(t, 1, 1<<10, packRaw, false)
	ds := []clusterqueue.Delivery{{Body: r.orphan()}, {Body: bytes.Clone(r.envs[0])}, {Body: r.orphan()}}
	orphans, err := r.db.resolveBorrowed(t.Context(), ds)
	require.NoError(t, err)
	require.Equal(t, []int{0, 2}, orphans)
	require.Equal(t, byte(clusterpayload.RawEnvelope), ds[1].Body[0])
}

func TestBorrowedResolveStopsWhenContextEnds(t *testing.T) {
	r := newBorrowRig(t, 1, 1<<10, packRaw, false)
	r.df.setFail(func(int) error { return errors.New("down") })
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	ds := []clusterqueue.Delivery{{Body: bytes.Clone(r.envs[0])}}
	orphans, err := r.db.resolveBorrowed(ctx, ds)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, orphans)
	require.Equal(t, byte(clusterpayload.BorrowedEnvelope), ds[0].Body[0])
	require.GreaterOrEqual(t, r.df.readCalls(), 2, "it retried with backoff")
}

func TestBorrowedFastPathAllocatesNothing(t *testing.T) {
	b := NewClusterBroker(&localClusterMachine{})
	ds := make([]clusterqueue.Delivery, 32)
	for i := range ds {
		ds[i].Body = []byte{clusterpayload.RawEnvelope, 0, 0, 0, 0, 0, 14, 1, 2, 3}
	}
	allocs := testing.AllocsPerRun(100, func() {
		if orphans, err := b.resolveBorrowed(context.Background(), ds); orphans != nil || err != nil {
			t.Fatal("unexpected result")
		}
		if isBorrowedEnvelope(ds[0].Body) {
			t.Fatal("raw is not borrowed")
		}
	})
	require.Zero(t, allocs)
}

func TestBorrowedPermanentFailures(t *testing.T) {
	t.Run("malformed_envelope", func(t *testing.T) {
		b := NewClusterBroker(&localClusterMachine{})
		ds := []clusterqueue.Delivery{{Body: []byte{clusterpayload.BorrowedEnvelope, 1, 2, 3}}}
		_, err := b.resolveBorrowed(t.Context(), ds)
		require.ErrorIs(t, err, errBorrowedPermanent)
		require.EqualValues(t, 1, b.borrowIntegrityFailures.Load())
	})
	t.Run("no_shard_reads", func(t *testing.T) {
		r := newBorrowRig(t, 1, 1<<10, packRaw, false)
		blind := NewClusterBroker(&localClusterMachine{})
		ds := []clusterqueue.Delivery{{Body: bytes.Clone(r.envs[0])}}
		_, err := blind.resolveBorrowed(t.Context(), ds)
		require.ErrorIs(t, err, errBorrowedPermanent)
	})
	t.Run("claim_returns_the_error", func(t *testing.T) {
		r := newBorrowRig(t, 1, 1<<10, packRaw, false)
		// A cluster without shard reads can't ever resolve.
		blind := NewClusterBroker(&localClusterMachine{})
		_, err := blind.DeclareQueue(borrowedDLQ, true, false, false, nil)
		require.NoError(t, err)
		info, err := blind.describe(t.Context(), borrowedDLQ)
		require.NoError(t, err)
		publish, err := clusterqueue.EncodeBorrowedDeadLetters(borrowedDLQ, info.Incarnation, [][]byte{r.envs[0]})
		require.NoError(t, err)
		_, err = blind.cluster.Submit(t.Context(), borrowedDLQ, publish)
		require.NoError(t, err)
		_, _, _, err = blind.GetMessageForGetOwned(borrowedDLQ, true, "reader")
		require.ErrorIs(t, err, errBorrowedPermanent)
	})
}

// A worker round for the DLQ's own dead-letter policy: reject the borrowed
// messages, then let advanceClusterDeadLetter send them on.
func rejectBorrowed(t *testing.T, r *borrowRig, count int) {
	t.Helper()
	t.Cleanup(func() { r.db.RequeueGetDeliveries("rejecter") })
	for range count {
		message, tag, _, err := r.db.GetMessageForGetOwned(borrowedDLQ, false, "rejecter")
		require.NoError(t, err)
		require.NotNil(t, message)
		require.NoError(t, r.db.NackGetDelivery(tag, false))
	}
}

func targetBodies(t *testing.T, b *ClusterBroker, n int) [][]byte {
	t.Helper()
	var out [][]byte
	for range n {
		message, _, _, err := b.GetMessageForGetOwned("target2", true, "tail")
		require.NoError(t, err)
		if message == nil {
			break
		}
		out = append(out, bytes.Clone(message.Body))
	}
	return out
}

func TestBorrowedWorkerResolvesThroughPayloadBudget(t *testing.T) {
	r := newBorrowRig(t, 2, 4<<10, packRaw, true)
	r.publish(r.envs...)
	rejectBorrowed(t, r, 2)
	require.True(t, r.df.pending())

	payload := semaphore.NewWeighted(clusterDeadLetterPayloadBudget)
	require.NoError(t, payload.Acquire(t.Context(), clusterDeadLetterPayloadBudget))
	cursor := deadLetterCursor{payload: payload}
	cursor, progress := r.db.advanceClusterDeadLetter(t.Context(), r.df, 1, cursor)
	require.False(t, progress, "no budget, so the borrowed entries are skipped for this round")
	require.Empty(t, targetBodies(t, r.db, 2))
	require.True(t, r.df.pending())

	payload.Release(clusterDeadLetterPayloadBudget)
	cursor.payload = payload
	for range 4 {
		cursor, _ = r.db.advanceClusterDeadLetter(t.Context(), r.df, 1, cursor)
	}
	require.False(t, r.df.pending(), "both dead letters left the DLQ's shard")
	got := targetBodies(t, r.db, 3)
	require.Len(t, got, 2)
	for i := range got {
		require.Equal(t, r.want[i].Body, got[i])
	}
	require.True(t, payload.TryAcquire(clusterDeadLetterPayloadBudget), "every acquired byte was given back")
	require.Zero(t, r.db.BorrowedOrphans())
}

func TestBorrowedWorkerSkipsWhileCustodianIsDown(t *testing.T) {
	r := newBorrowRig(t, 1, 4<<10, packRaw, true)
	r.publish(r.envs[0])
	rejectBorrowed(t, r, 1)
	r.df.setFail(func(int) error { return errors.New("no leader") })
	_, progress := r.db.advanceClusterDeadLetter(t.Context(), r.df, 1, deadLetterCursor{})
	require.False(t, progress)
	require.True(t, r.df.pending(), "nothing was planned or lost")
	require.Empty(t, r.df.localUpdates, "a skipped entry commits no plan")

	r.df.setFail(nil)
	var cursor deadLetterCursor
	for range 3 {
		cursor, _ = r.db.advanceClusterDeadLetter(t.Context(), r.df, 1, cursor)
	}
	require.False(t, r.df.pending())
	require.Equal(t, [][]byte{r.want[0].Body}, targetBodies(t, r.db, 2))
}

func TestBorrowedWorkerRequeriesUnservedEntriesNextRound(t *testing.T) {
	r := newBorrowRig(t, 3, 1<<20-1024, packRaw, true)
	r.publish(r.envs...)
	rejectBorrowed(t, r, 3)
	var cursor deadLetterCursor
	cursor, progress := r.db.advanceClusterDeadLetter(t.Context(), r.df, 1, cursor)
	require.True(t, progress)
	require.Len(t, cursor.receipts, 2, "the read served two bodies, and the third waits for the next round")
	for range 12 {
		cursor, _ = r.db.advanceClusterDeadLetter(t.Context(), r.df, 1, cursor)
		if !r.df.pending() {
			break
		}
	}
	require.False(t, r.df.pending())
	got := targetBodies(t, r.db, 4)
	require.Len(t, got, 3, "all three arrived exactly once")
	seen := map[byte]bool{}
	for _, body := range got {
		seen[body[0]] = true
	}
	require.Len(t, seen, 3)
	require.Zero(t, r.db.BorrowedOrphans())
}

func TestBorrowedWorkerPageMarksBorrowedEntries(t *testing.T) {
	r := newBorrowRig(t, 2, 1<<10, packRaw, false)
	plain := clusterqueue.DeadLetterPageEntry{DeadLetterTransfer: clusterqueue.DeadLetterTransfer{ID: 7}, Body: []byte{clusterpayload.RawEnvelope}}
	entries := []clusterqueue.DeadLetterPageEntry{
		{DeadLetterTransfer: clusterqueue.DeadLetterTransfer{ID: 5}, Body: bytes.Clone(r.envs[0])},
		plain,
		{DeadLetterTransfer: clusterqueue.DeadLetterTransfer{ID: 9}, Body: r.orphan()},
	}
	payload := semaphore.NewWeighted(1 << 20)
	borrowed, orphans, held := r.db.resolveDeadLetterSources(t.Context(), deadLetterLane{shard: 1}, entries, payload)
	require.Equal(t, map[uint64]bool{5: true, 9: true}, borrowed)
	require.Equal(t, []int{2}, orphans, "only the entry whose body the custodian lacks")
	require.EqualValues(t, len(r.stored[0]), held)
	require.Equal(t, byte(clusterpayload.RawEnvelope), entries[0].Body[0], "entry 5 resolved")
	require.Equal(t, byte(clusterpayload.BorrowedEnvelope), entries[2].Body[0], "an orphan stays skipped")
	require.Equal(t, []byte{clusterpayload.RawEnvelope}, entries[1].Body)
	require.False(t, payload.TryAcquire(1<<20), "the resolved bytes are still held")
	payload.Release(held)
	require.True(t, payload.TryAcquire(1<<20))

	borrowed, orphans, held = r.db.resolveDeadLetterSources(t.Context(), deadLetterLane{shard: 1}, []clusterqueue.DeadLetterPageEntry{plain}, payload)
	require.Nil(t, borrowed)
	require.Empty(t, orphans)
	require.Zero(t, held)
}

func TestBorrowedDeliveryOnRealNode(t *testing.T) {
	caches := clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)
	node, err := cluster.OpenLocal(cluster.Config{Directory: t.TempDir(), Shards: 1, ProcessDurability: true, ExperimentalAssignments: true,
		NewMachine: func(id uint64) clusterraft.Machine { return NewClusterHotPayloadMachine(caches.ForShard(id)) }})
	require.NoError(t, err)
	defer node.Close()
	b := NewClusterBroker(node)

	stageRefSource(t, b, "source", "target", refBodies(2, 8<<10))
	wire, err := node.ReadLocalWork(t.Context(), 1, func(m clusterraft.Machine) (func() ([]byte, error), int, error) {
		encode, size, _ := m.(*ClusterMachine).queues.CaptureDeadLetterPage(0, 0)
		return encode, size, nil
	})
	require.NoError(t, err)
	page, err := clusterqueue.DecodeDeadLetterPage(wire)
	require.NoError(t, err)
	require.Len(t, page.Entries, 2)
	var plans, lends []clusterqueue.DeadLetterUpdate
	for _, entry := range page.Entries {
		plans = append(plans, clusterqueue.DeadLetterUpdate{ID: entry.ID, Plan: []string{borrowedDLQ}})
		lends = append(lends, clusterqueue.DeadLetterUpdate{ID: entry.ID, Lend: borrowedDLQ})
	}
	require.EqualValues(t, 3, submitClusterDeadLetterUpdates(t.Context(), node, 1, plans))
	require.EqualValues(t, 3, submitClusterDeadLetterUpdates(t.Context(), node, 1, lends))

	_, err = b.DeclareQueue(borrowedDLQ, true, false, false, nil)
	require.NoError(t, err)
	r := &borrowRig{t: t}
	var envs [][]byte
	var want []*protocol.Message
	for _, entry := range page.Entries {
		header, message := deadLetterCopy(t, b, entry)
		want = append(want, message)
		envs = append(envs, r.envelope(header, entry.ID, bytes.Clone(entry.Body)))
	}
	info, err := b.describe(t.Context(), borrowedDLQ)
	require.NoError(t, err)
	command, err := clusterqueue.EncodeBorrowedDeadLetters(borrowedDLQ, info.Incarnation, envs)
	require.NoError(t, err)
	reply, err := node.Submit(t.Context(), borrowedDLQ, command)
	require.NoError(t, err)
	result, err := clusterqueue.DecodeResponse(reply)
	require.NoError(t, err)
	require.NoError(t, result.Err())

	consumer := &protocol.Consumer{ID: "real", PrefetchCount: 10, Messages: make(chan *protocol.Delivery, 10), Cancel: make(chan struct{})}
	require.NoError(t, b.RegisterConsumer(borrowedDLQ, consumer.ID, consumer))
	t.Cleanup(func() { _ = b.UnregisterConsumer(consumer.ID) })
	b.mu.Lock()
	require.True(t, b.consumers[consumer.ID].session.autoAssign, "this consumer takes assignment pages")
	b.mu.Unlock()
	for i := range want {
		got := nextDelivery(t, consumer, 5*time.Second)
		require.NotNil(t, got, "delivery %d", i)
		requireSameMessage(t, want[i], got)
	}
	require.Zero(t, b.BorrowedOrphans())
	get, _, _, err := b.GetMessageForGetOwned("target", true, "reader")
	require.NoError(t, err)
	require.Nil(t, get, "the source's dead letters were lent, so nothing was copied")
}

func BenchmarkResolveBorrowedFastPath(b *testing.B) {
	cb := NewClusterBroker(&localClusterMachine{})
	ds := make([]clusterqueue.Delivery, 32)
	for i := range ds {
		ds[i].Body = []byte{clusterpayload.RawEnvelope, 0, 0, 0, 0, 0, 14, 1, 2, 3}
	}
	b.ReportAllocs()
	for b.Loop() {
		if orphans, err := cb.resolveBorrowed(context.Background(), ds); orphans != nil || err != nil {
			b.Fatal("unexpected result")
		}
	}
}

// clusterBorrowedMaxStored caps what a borrowed envelope may name, and the
// machine checks the same envelopes against its own limit. If they drift apart,
// a lend the worker builds could be refused for good, or the reverse.
func TestBorrowedMaxStoredIsClusterqueueMessageLimit(t *testing.T) {
	require.Equal(t, clusterqueue.MaxPublishEnvelopeBytes+math.MaxUint16, clusterBorrowedMaxStored)
}

// A custodian read slower than any wait a round gives it still serves the
// dead letters. Before, each round cut the read off at 750 ms and started over
// on the next, so no borrowed body was ever resolved and nothing moved.
func TestBorrowedWorkerAdoptsASlowCustodianRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newBorrowRig(t, 3, 1<<10, packRaw, true)
		r.publish(r.envs...)
		rejectBorrowed(t, r, 3)
		// The rejecter's get session renews on a ticker until it is requeued.
		defer r.db.RequeueGetDeliveries("rejecter")
		release := r.holdReads()

		cursor, progress := r.db.advanceClusterDeadLetter(t.Context(), r.df, 1, deadLetterCursor{})
		require.False(t, progress, "the round stops waiting for the read")
		require.True(t, r.df.pending())
		read := r.laneRead(deadLetterLane{shard: 1})
		require.NotNil(t, read, "the read outlived its round")
		require.False(t, read.finished())
		close(release)
		synctest.Wait()
		require.True(t, read.finished())
		calls := r.df.readCalls()
		cursor, progress = r.db.advanceClusterDeadLetter(t.Context(), r.df, 1, cursor)
		require.True(t, progress, "the next round took the read's answer")
		require.Equal(t, calls, r.df.readCalls(), "without reading again")
		for range 12 {
			cursor, _ = r.db.advanceClusterDeadLetter(t.Context(), r.df, 1, cursor)
			if !r.df.pending() {
				break
			}
		}
		require.False(t, r.df.pending(), "every dead letter moved")
		got := targetBodies(t, r.db, 4)
		r.db.RequeueGetDeliveries("tail")
		require.Len(t, got, 3, "all three arrived exactly once")
	})
}

// Two lanes of a shard hold disjoint dead letters lent by one custodian, here
// entries 5 and 6. Each lane reads its own entries, and only the lane that
// started a read takes and retires it. Before, the custodian had one read in
// flight for every lane: lane B joined lane A's read, retired it and adopted
// nothing, so B's entry waited for a later round and A, when its own round had
// stopped waiting, read the custodian a second time.
func TestBorrowedLanesReadTheirOwnEntries(t *testing.T) {
	laneA, laneB := deadLetterLane{shard: 1, lane: 0}, deadLetterLane{shard: 1, lane: 1}
	t.Run("healthy custodian", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newBorrowRig(t, 2, 1<<10, packRaw, false)
			release := r.holdReads()
			a := r.laneRound(t, laneA, 5, 0)
			synctest.Wait()
			b := r.laneRound(t, laneB, 6, 1)
			synctest.Wait()
			require.Equal(t, 2, r.df.readCalls(), "both lanes read the custodian at once")
			close(release)
			require.True(t, <-a, "lane A resolved its entry")
			require.True(t, <-b, "lane B resolved its entry")
			require.Empty(t, r.reads(), "each read was retired by its own lane")
		})
	})
	t.Run("slow custodian", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newBorrowRig(t, 2, 1<<10, packRaw, false)
			release := r.holdReads()
			require.False(t, <-r.laneRound(t, laneA, 5, 0), "lane A's round stops waiting for its read")
			require.Equal(t, 1, r.df.readCalls())
			b := r.laneRound(t, laneB, 6, 1)
			synctest.Wait()
			require.Equal(t, 2, r.df.readCalls(), "lane B reads its own entry instead of joining A's read")
			close(release)
			require.True(t, <-b, "lane B resolved its entry")
			synctest.Wait()
			read := r.laneRead(laneA)
			require.NotNil(t, read, "lane B left lane A's read for lane A")
			require.True(t, read.finished())
			require.True(t, <-r.laneRound(t, laneA, 5, 0), "lane A's next round takes the read that outlived its first")
			require.Equal(t, 2, r.df.readCalls(), "without reading the custodian again")
			require.Empty(t, r.reads())
		})
	})
	t.Run("one lane, other entries", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newBorrowRig(t, 2, 1<<10, packRaw, false)
			release := r.holdReads()
			require.False(t, <-r.laneRound(t, laneA, 5, 0), "lane A's round stops waiting for its read")
			close(release)
			synctest.Wait()
			read := r.laneRead(laneA)
			require.True(t, read.finished())
			require.False(t, <-r.laneRound(t, laneA, 6, 1), "a page of other entries waits while the lane reads the custodian")
			require.Same(t, read, r.laneRead(laneA), "and leaves the read for the entry it was for")
			require.True(t, <-r.laneRound(t, laneA, 5, 0), "which the lane's next round over it takes")
			require.Equal(t, 1, r.df.readCalls(), "without reading the custodian again")
			require.True(t, <-r.laneRound(t, laneA, 6, 1), "and the other entry is read in turn")
		})
	})
}

// A read whose entries left the lane before any round took its answer would
// hold its bodies, which payload does not count, for as long as the lane runs.
// The lane drops it once it is finished and a whole sweep has gone by without
// a batch among its entries.
func TestBorrowedLaneDropsAReadNoRoundTakes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newBorrowRig(t, 1, 1<<10, packRaw, false)
		release := r.holdReads()
		lane := deadLetterLane{shard: 1}
		require.False(t, <-r.laneRound(t, lane, 5, 0), "the round stops waiting for its read")
		read := r.laneRead(lane)
		require.NotNil(t, read)

		lane.sweep = 3
		r.db.resolveDeadLetterSources(t.Context(), lane, nil, nil)
		require.Same(t, read, r.laneRead(lane), "a read still running stays with its lane")
		close(release)
		synctest.Wait()
		require.True(t, read.finished())

		lane.sweep = 1
		r.db.resolveDeadLetterSources(t.Context(), lane, nil, nil)
		require.Same(t, read, r.laneRead(lane), "the next sweep may not have reached its entries yet")
		lane.sweep = 2
		r.db.resolveDeadLetterSources(t.Context(), lane, nil, nil)
		require.Empty(t, r.reads(), "a whole sweep went by without them")
	})
}

// A lane that ends, here because its shard lost the lead, ends its custodian
// reads and forgets them: no later round of it would take their answers.
func TestBorrowedLaneEndsItsReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newBorrowRig(t, 1, 1<<10, packRaw, true)
		r.publish(r.envs...)
		rejectBorrowed(t, r, 1)
		// Its get session renews on a ticker. Ended now, the bubble has no
		// clock left but the lane's, and a lane that hangs is a deadlock.
		r.db.RequeueGetDeliveries("rejecter")
		r.holdReads()
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			r.db.runClusterDeadLetterShard(t.Context(), r.df, 1, make(chan struct{}, 1), semaphore.NewWeighted(clusterDeadLetterPayloadBudget))
		}()
		synctest.Wait()
		read := r.laneRead(deadLetterLane{shard: 1})
		require.NotNil(t, read, "the lane is reading the custodian")
		r.df.setNotLeader(true)
		<-ended
		require.True(t, read.finished(), "the read ended with its lane")
		require.Empty(t, r.reads(), "and the lane forgot it")
		require.True(t, r.df.pending())
	})
}

// holdReads holds every fenced read of the custodian until the returned
// channel is closed.
func (r *borrowRig) holdReads() chan struct{} {
	release := make(chan struct{})
	r.df.qmu.Lock()
	r.df.held, r.df.release = true, release
	r.df.qmu.Unlock()
	return release
}

// laneRound runs one round of lane over a page that holds the rig's envelope
// i as entry id. It reports whether the round resolved the entry.
func (r *borrowRig) laneRound(t *testing.T, lane deadLetterLane, id uint64, i int) <-chan bool {
	t.Helper()
	entries := []clusterqueue.DeadLetterPageEntry{{DeadLetterTransfer: clusterqueue.DeadLetterTransfer{ID: id}, Body: bytes.Clone(r.envs[i])}}
	resolved := make(chan bool, 1)
	go func() {
		payload := semaphore.NewWeighted(1 << 20)
		_, orphans, held := r.db.resolveDeadLetterSources(t.Context(), lane, entries, payload)
		payload.Release(held)
		resolved <- len(orphans) == 0 && held == int64(len(r.stored[i])) && !isBorrowedEnvelope(entries[0].Body)
	}()
	return resolved
}

// laneRead is lane's read of the rig's custodian, or nil.
func (r *borrowRig) laneRead(lane deadLetterLane) *deadLetterBodyRead {
	r.db.deadLetterBodies.mu.Lock()
	defer r.db.deadLetterBodies.mu.Unlock()
	return r.db.deadLetterBodies.inFlight[deadLetterReadKey{lane.shard, lane.lane, 1}]
}

func (r *borrowRig) reads() map[deadLetterReadKey]*deadLetterBodyRead {
	r.db.deadLetterBodies.mu.Lock()
	defer r.db.deadLetterBodies.mu.Unlock()
	return maps.Clone(r.db.deadLetterBodies.inFlight)
}
