package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

// refMoveFixture is a one-shard worker. Its copy and by-reference sends can
// be refused on demand, every committed command is recorded so that a second
// fixture can replay the same replicated log, and sameShard decides whether
// the dead-letter target lives on the advance shard.
type refMoveFixture struct {
	deadLetterWorkerFixture
	mu        sync.Mutex
	crossed   bool
	copyErr   error
	refErr    error
	refReply  []byte
	kinds     map[clusterqueue.QueueCommandKind]int
	authOnly  int
	committed [][]byte
}

func newRefMoveFixture(t *testing.T, version uint8) (*ClusterBroker, *refMoveFixture) {
	t.Helper()
	f := &refMoveFixture{kinds: map[clusterqueue.QueueCommandKind]int{}}
	b := NewClusterBroker(f)
	if version != 0 {
		upgrade, err := clusterqueue.EncodeUpgradeMachine(version)
		require.NoError(t, err)
		_, err = f.Submit(t.Context(), "", upgrade)
		require.NoError(t, err)
	}
	return b, f
}

func (f *refMoveFixture) WorkShard(string) uint64 {
	if f.crossed {
		return 2
	}
	return 1
}

func (f *refMoveFixture) intercept(data []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil {
		return nil, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.kinds[command.Kind]++
	if command.DeadLetterUpdates != nil {
		authOnly := true
		for _, update := range *command.DeadLetterUpdates {
			authOnly = authOnly && update.Authorize != ""
		}
		if authOnly {
			f.authOnly++
		}
	}
	switch command.Kind {
	case clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch:
		return nil, f.copyErr
	case clusterqueue.MoveDeadLetterRefs:
		return f.refReply, f.refErr
	}
	return nil, nil
}

func (f *refMoveFixture) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	if _, err := f.intercept(data); err != nil {
		return nil, err
	}
	reply, err := f.deadLetterWorkerFixture.Submit(ctx, key, data)
	if err == nil {
		f.record(data)
	}
	return reply, err
}

func (f *refMoveFixture) SubmitLocalWork(ctx context.Context, shard uint64, data []byte) ([]byte, error) {
	fake, err := f.intercept(data)
	if err != nil {
		return nil, err
	}
	if fake != nil {
		return fake, nil
	}
	reply, err := f.deadLetterWorkerFixture.SubmitLocalWork(ctx, shard, data)
	if err == nil {
		f.record(data)
	}
	return reply, err
}

func (f *refMoveFixture) record(data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.committed = append(f.committed, bytes.Clone(data))
}

func (f *refMoveFixture) count(kinds ...clusterqueue.QueueCommandKind) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, kind := range kinds {
		total += f.kinds[kind]
	}
	return total
}

func (f *refMoveFixture) copies() int {
	return f.count(clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch)
}

func (f *refMoveFixture) setErrors(copyErr, refErr error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.copyErr, f.refErr = copyErr, refErr
}

func (f *refMoveFixture) pending() bool {
	f.localClusterMachine.mu.Lock()
	defer f.localClusterMachine.mu.Unlock()
	return f.machine.queues.HasDeadLetters()
}

func (f *refMoveFixture) authorizeOnlyRounds() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.authOnly
}

// replayInto applies every committed command to a fresh fixture, so both end
// with the same replicated state, rejection timestamps included.
func (f *refMoveFixture) replayInto(t *testing.T, other *refMoveFixture) {
	t.Helper()
	f.mu.Lock()
	log := f.committed
	f.mu.Unlock()
	for _, data := range log {
		_, err := other.localClusterMachine.Submit(t.Context(), "", data)
		require.NoError(t, err)
	}
}

var refPolicy = func(target string) map[string]interface{} {
	return map[string]interface{}{
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": target,
		"x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	}
}

// stageRefSource declares source (dead-lettering into target) and target,
// publishes one message per body and rejects each without requeue.
func stageRefSource(t *testing.T, b *ClusterBroker, source, target string, bodies [][]byte) {
	t.Helper()
	_, err := b.DeclareQueue(source, true, false, false, refPolicy(target))
	require.NoError(t, err)
	_, err = b.DeclareQueue(target, true, false, false, nil)
	require.NoError(t, err)
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	for _, body := range bodies {
		require.NoError(t, b.PublishMessage("", source, &protocol.Message{Body: body, MessageID: "m"}))
		_, tag, _, err := b.GetMessageForGetOwned(source, false, "reader")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))
	}
}

func refBodies(count, size int) [][]byte {
	bodies := make([][]byte, count)
	for i := range bodies {
		bodies[i] = bytes.Repeat([]byte{byte('a' + i)}, size)
	}
	return bodies
}

// drain runs worker rounds until nothing is pending.
func drain(t *testing.T, b *ClusterBroker, f *refMoveFixture) {
	t.Helper()
	var cursor deadLetterCursor
	for range 20 {
		if !f.pending() {
			return
		}
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	}
	require.False(t, f.pending(), "dead letters still pending")
}

func claimAll(t *testing.T, b *ClusterBroker, queue string, count int) []clusterqueue.Delivery {
	t.Helper()
	session, err := b.openSession(t.Context(), queue, false, 100, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.release() })
	deliveries := make([]clusterqueue.Delivery, 0, count)
	for range count {
		res, err := session.run(t.Context(), clusterqueue.ClaimMessage, 0)
		require.NoError(t, err)
		delivery := res.Result.Delivery
		delivery.Body = bytes.Clone(delivery.Body)
		deliveries = append(deliveries, delivery)
	}
	return deliveries
}

func TestClusterDeadLetterFallsBackToRefMoveWhenBusy(t *testing.T) {
	const count = 8
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	stageRefSource(t, b, "source", "destination", refBodies(count, 4<<10))
	f.setErrors(clusterraft.ErrQuotaPressure, nil)

	_, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.True(t, progress)
	require.False(t, f.pending(), "every dead letter moved")
	require.EqualValues(t, count, b.DeadLetterRefMoves())
	require.Equal(t, 1, f.count(clusterqueue.MoveDeadLetterRefs), "one batch of eight")
	require.Equal(t, 1, f.copies(), "the copy was refused once, then the page went by reference")
	f.mu.Lock()
	for _, data := range f.committed {
		command, err := clusterqueue.DecodeCommand(data)
		require.NoError(t, err)
		require.NotEqual(t, clusterqueue.PublishDeadLetterBatch, command.Kind, "no copy was applied")
	}
	f.mu.Unlock()
	info, err := b.describe(t.Context(), "destination")
	require.NoError(t, err)
	require.EqualValues(t, count, info.Ready)
}

func TestClusterDeadLetterCopiesWhenNotBusy(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	stageRefSource(t, b, "source", "destination", refBodies(4, 1<<10))
	drain(t, b, f)
	require.Zero(t, f.count(clusterqueue.MoveDeadLetterRefs))
	require.Zero(t, b.DeadLetterRefMoves())
}

func TestClusterDeadLetterRefMoveMatchesCopyBytes(t *testing.T) {
	for _, tc := range []struct {
		name         string
		pack, small  bool
		size         int
		wantPacked   bool
		wantEnvelope byte
	}{
		{"raw", false, false, 4 << 10, false, 1},
		{"pack", true, false, 64 << 10, true, 2},
		{"pack-small", true, true, 4 << 10, true, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const count = 3
			byRef, fRef := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
			byRef.compressBodies, byRef.compressSmallBodies = tc.pack, tc.small
			stageRefSource(t, byRef, "source", "destination", refBodies(count, tc.size))

			byCopy, fCopy := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
			byCopy.compressBodies, byCopy.compressSmallBodies = tc.pack, tc.small
			fRef.replayInto(t, fCopy)

			fRef.setErrors(clusterraft.ErrQuotaPressure, nil)
			drain(t, byRef, fRef)
			drain(t, byCopy, fCopy)
			require.EqualValues(t, count, byRef.DeadLetterRefMoves())
			require.Zero(t, byCopy.DeadLetterRefMoves())
			require.Zero(t, fCopy.count(clusterqueue.MoveDeadLetterRefs))

			viaRef := claimAll(t, byRef, "destination", count)
			viaCopy := claimAll(t, byCopy, "destination", count)
			for i := range viaRef {
				require.Equal(t, tc.wantPacked, viaRef[i].Packed, "message %d", i)
				require.Equal(t, tc.wantEnvelope, viaRef[i].Body[0], "message %d", i)
				require.Equal(t, viaCopy[i].Packed, viaRef[i].Packed, "message %d", i)
				// The header's table keys are written in map order, so two
				// encodes of one header can differ. The shared payload
				// can't, and the decoded messages must agree.
				copySkip, err := clusterEnvelopeHeaderLen(viaCopy[i].Body)
				require.NoError(t, err)
				refSkip, err := clusterEnvelopeHeaderLen(viaRef[i].Body)
				require.NoError(t, err)
				require.Equal(t, viaCopy[i].Body[copySkip:], viaRef[i].Body[refSkip:], "message %d stored payload", i)
				want, err := decodeStoredClusterMessage(viaCopy[i].Body, viaCopy[i].Packed)
				require.NoError(t, err)
				got, err := decodeStoredClusterMessage(viaRef[i].Body, viaRef[i].Packed)
				require.NoError(t, err)
				require.Equal(t, want, got, "message %d decoded", i)
				require.Equal(t, refBodies(count, tc.size)[i], got.Body)
			}
		})
	}
}

func xDeathCount(t *testing.T, message *protocol.Message, queue string) int64 {
	t.Helper()
	entries, ok := message.Headers["x-death"].([]interface{})
	require.True(t, ok, "x-death is an array: %T", message.Headers["x-death"])
	for _, entry := range entries {
		table, ok := entry.(map[string]interface{})
		require.True(t, ok, "x-death entry is a table: %T", entry)
		if table["queue"] == queue {
			count, ok := table["count"].(int64)
			require.True(t, ok, "count is int64: %T", table["count"])
			return count
		}
	}
	t.Fatalf("no x-death entry for %q", queue)
	return 0
}

func TestClusterDeadLetterRefMoveCycleIncrementsXDeath(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	f.setErrors(clusterraft.ErrQuotaPressure, nil)
	body := bytes.Repeat([]byte("cycle"), 1000)
	for name, target := range map[string]string{"a": "b", "b": "a"} {
		_, err := b.DeclareQueue(name, true, false, false, refPolicy(target))
		require.NoError(t, err)
	}
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	require.NoError(t, b.PublishMessage("", "a", &protocol.Message{Body: body, MessageID: "m"}))

	for _, queue := range []string{"a", "b", "a"} {
		_, tag, _, err := b.GetMessageForGetOwned(queue, false, "reader")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))
		drain(t, b, f)
	}
	require.EqualValues(t, 3, b.DeadLetterRefMoves())
	message, _, _, err := b.GetMessageForGetOwned("b", false, "reader")
	require.NoError(t, err)
	require.Equal(t, body, message.Body)
	require.EqualValues(t, 2, xDeathCount(t, message, "a"))
	require.EqualValues(t, 1, xDeathCount(t, message, "b"))
}

func TestClusterDeadLetterNoRefMoveBelowVersion2(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionIndexed)
	stageRefSource(t, b, "source", "destination", refBodies(3, 1<<10))
	f.setErrors(clusterraft.ErrQuotaPressure, nil)
	var cursor deadLetterCursor
	for range 3 {
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	}
	require.Zero(t, f.count(clusterqueue.MoveDeadLetterRefs), "a version 1 shard refuses kind 25")
	require.Zero(t, b.DeadLetterRefMoves())
	require.True(t, f.pending(), "entries stay pending")
}

func TestClusterDeadLetterCrossShardNeverRefMoves(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	f.crossed = true
	stageRefSource(t, b, "source", "destination", refBodies(3, 1<<10))
	f.setErrors(clusterraft.ErrQuotaPressure, nil)
	var cursor deadLetterCursor
	for range 3 {
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	}
	require.Zero(t, f.count(clusterqueue.MoveDeadLetterRefs))
	require.Positive(t, f.copies())
	require.True(t, f.pending())
}

func TestClusterDeadLetterNoRefMoveOnPlainBusy(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	stageRefSource(t, b, "source", "destination", refBodies(3, 1<<10))
	f.setErrors(clusterraft.ErrBusy, nil)
	var cursor deadLetterCursor
	for range 3 {
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	}
	require.Zero(t, f.count(clusterqueue.MoveDeadLetterRefs), "busy without journal pressure is not a reason to pin extents")
	require.Positive(t, f.copies())
	require.True(t, f.pending())
}

func TestClusterDeadLetterRestOfPageGoesStraightToRefMoves(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	stageRefSource(t, b, "source-0", "target-0", refBodies(1, 1<<10))
	stageRefSource(t, b, "source-1", "target-1", refBodies(1, 1<<10))
	stageRefSource(t, b, "source-2", "target-2", refBodies(1, 1<<10))
	f.setErrors(clusterraft.ErrQuotaPressure, nil)

	_, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.True(t, progress)
	require.False(t, f.pending())
	require.Equal(t, 3, f.count(clusterqueue.MoveDeadLetterRefs), "one batch per target")
	require.Equal(t, 1, f.copies(), "only the first batch was tried as a copy")
	require.EqualValues(t, 3, b.DeadLetterRefMoves())
}

func TestClusterDeadLetterRefCapacityReplySkipsShardForASecond(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	stageRefSource(t, b, "source", "destination", refBodies(3, 1<<10))
	f.setErrors(clusterraft.ErrQuotaPressure, nil)
	f.refReply = fakeRefReply(t, clusterqueue.QueueResponse{Code: "capacity"})

	cursor, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.True(t, progress, "the plan commit is progress")
	require.Equal(t, 1, f.count(clusterqueue.MoveDeadLetterRefs))
	require.True(t, cursor.refSkipUntil.After(time.Now()))
	require.LessOrEqual(t, time.Until(cursor.refSkipUntil), time.Second)

	cursor = deadLetterCursor{refSkipUntil: cursor.refSkipUntil, pressureBackoff: cursor.pressureBackoff}
	cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.Equal(t, 1, f.count(clusterqueue.MoveDeadLetterRefs), "skipped while the second runs")
	require.Equal(t, 2, f.copies())

	cursor.refSkipUntil = time.Now().Add(-time.Millisecond)
	cursor = deadLetterCursor{refSkipUntil: cursor.refSkipUntil}
	b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.Equal(t, 2, f.count(clusterqueue.MoveDeadLetterRefs), "by-reference is tried again after the skip")
	require.True(t, f.pending(), "nothing moved")
}

func TestClusterDeadLetterRefReplyAcceptance(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply clusterqueue.QueueResponse
		want  uint64
	}{
		{"all applied", clusterqueue.QueueResponse{DeadLetterApplied: 0b11, Count: 2}, 2},
		{"partial invalid command", clusterqueue.QueueResponse{DeadLetterApplied: 0b01, Count: 1, Code: "invalid-command"}, 1},
		{"partial capacity", clusterqueue.QueueResponse{DeadLetterApplied: 0b10, Count: 1, Code: "capacity"}, 1},
		{"partial unknown failure", clusterqueue.QueueResponse{DeadLetterApplied: 0b01, Count: 1, Code: "not-found"}, 0},
		{"bits past the batch", clusterqueue.QueueResponse{DeadLetterApplied: 0b111, Count: 3}, 0},
		{"count disagrees", clusterqueue.QueueResponse{DeadLetterApplied: 0b11, Count: 1}, 0},
		{"nothing applied", clusterqueue.QueueResponse{Code: "invalid-command"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
			stageRefSource(t, b, "source", "destination", refBodies(2, 1<<10))
			f.setErrors(clusterraft.ErrQuotaPressure, nil)
			f.refReply = fakeRefReply(t, tc.reply)
			b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
			require.Equal(t, tc.want, b.DeadLetterRefMoves())
		})
	}
}

func TestClusterDeadLetterSplitsRefBatchAtCapacity(t *testing.T) {
	// 31 prefixes of 3 KiB fit the 32 record limit but not 64 KiB.
	const count = 31
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	_, err := b.DeclareQueue("source", true, false, false, refPolicy("destination"))
	require.NoError(t, err)
	_, err = b.DeclareQueue("destination", true, false, false, nil)
	require.NoError(t, err)
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	for i := range count {
		require.NoError(t, b.PublishMessage("", "source", &protocol.Message{
			Body: []byte{byte(i)}, Headers: map[string]interface{}{"pad": string(bytes.Repeat([]byte("x"), 3<<10))},
		}))
		_, tag, _, err := b.GetMessageForGetOwned("source", false, "reader")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))
	}
	f.setErrors(clusterraft.ErrQuotaPressure, nil)
	drain(t, b, f)
	require.EqualValues(t, count, b.DeadLetterRefMoves())
	require.Greater(t, f.count(clusterqueue.MoveDeadLetterRefs), 1, "the encoder refused one 64 KiB+ command, so the batch was halved")
}

func fakeRefReply(t *testing.T, r clusterqueue.QueueResponse) []byte {
	t.Helper()
	metadata, err := json.Marshal(r)
	require.NoError(t, err)
	frame := []byte{1}
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(metadata)))
	frame = binary.BigEndian.AppendUint32(frame, 0)
	return append(frame, metadata...)
}

func TestClusterEnvelopeHeaderLen(t *testing.T) {
	message := &protocol.Message{Exchange: "ex", RoutingKey: "key", Body: []byte("payload"), MessageID: "m"}
	header, err := encodeClusterMessageHeader(message)
	require.NoError(t, err)
	envelope := append(bytes.Clone(header), message.Body...)
	got, err := clusterEnvelopeHeaderLen(envelope)
	require.NoError(t, err)
	require.Equal(t, len(header), got)
	got, err = clusterEnvelopeHeaderLen(header)
	require.NoError(t, err)
	require.Equal(t, len(header), got, "a body-less header is complete")

	for name, data := range map[string][]byte{
		"empty": nil, "short": header[:6], "truncated": header[:len(header)-1],
		"short exchange": {1, 200, 0, 0, 0, 0, 1, 'x'},
	} {
		_, err := clusterEnvelopeHeaderLen(data)
		require.Error(t, err, name)
	}
	huge := bytes.Clone(header)
	binary.BigEndian.PutUint32(huge[3:7], 1<<31)
	_, err = clusterEnvelopeHeaderLen(huge)
	require.Error(t, err)
}

// A shard whose destination keeps refusing under journal pressure must not
// keep committing Authorize-only source entries at the retry rate: each one is
// journal growth that nothing frees.
func TestClusterDeadLetterPressureBacksOffAndSkipsAuthorizeRounds(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the worker for five seconds")
	}
	const count = 4
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	stageRefSource(t, b, "source", "destination", refBodies(count, 1<<10))
	f.setErrors(clusterraft.ErrQuotaPressure, clusterraft.ErrQuotaPressure)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runClusterDeadLetterShard(ctx, f, 1, make(chan struct{}, 1), semaphore.NewWeighted(clusterDeadLetterPayloadBudget))
	}()
	time.Sleep(5 * time.Second)
	sends := f.copies() + f.count(clusterqueue.MoveDeadLetterRefs)
	rounds := f.authorizeOnlyRounds()
	require.True(t, f.pending())
	require.LessOrEqual(t, rounds, 8, "Authorize-only rounds")
	require.LessOrEqual(t, sends, 16, "send attempts: a copy and a by-reference try per round")
	require.GreaterOrEqual(t, rounds, 3, "the worker keeps trying")

	f.setErrors(nil, nil)
	require.Eventually(t, func() bool { return !f.pending() }, 5*time.Second, 20*time.Millisecond,
		"once refusals stop the backlog moves within one backoff period")
	cancel()
	<-done
}

// A cross-shard copy is routed to a remote leader, and the refusal comes back
// as the routed error: unavailable wrapping the pressure sentinel. The backoff
// must engage exactly as it does for a direct refusal.
func TestClusterDeadLetterCrossShardPressureBacksOff(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the worker for five seconds")
	}
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	f.crossed = true
	stageRefSource(t, b, "source", "destination", refBodies(4, 1<<10))
	routed := fmt.Errorf("%w: %w", cluster.ErrUnavailable, clusterraft.ErrQuotaPressure)
	f.setErrors(routed, routed)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runClusterDeadLetterShard(ctx, f, 1, make(chan struct{}, 1), semaphore.NewWeighted(clusterDeadLetterPayloadBudget))
	}()
	time.Sleep(5 * time.Second)
	rounds := f.authorizeOnlyRounds()
	require.True(t, f.pending())
	require.LessOrEqual(t, rounds, 6, "Authorize-only rounds")
	require.GreaterOrEqual(t, rounds, 3, "the worker keeps trying")
	require.Zero(t, f.count(clusterqueue.MoveDeadLetterRefs), "cross-shard never moves by reference")

	f.setErrors(nil, nil)
	require.Eventually(t, func() bool { return !f.pending() }, 5*time.Second, 20*time.Millisecond)
	cancel()
	<-done
}

func TestClusterDeadLetterPressureBackoffDoublesAndResets(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	stageRefSource(t, b, "source", "destination", refBodies(2, 1<<10))
	f.setErrors(clusterraft.ErrQuotaPressure, clusterraft.ErrQuotaPressure)

	var cursor deadLetterCursor
	var got []time.Duration
	for range 8 {
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{pressureBackoff: cursor.pressureBackoff})
		got = append(got, cursor.pressureBackoff)
	}
	require.Equal(t, []time.Duration{
		100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
		1600 * time.Millisecond, 3200 * time.Millisecond, 3200 * time.Millisecond, 3200 * time.Millisecond,
	}, got)

	f.setErrors(nil, nil)
	cursor, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{pressureBackoff: cursor.pressureBackoff})
	require.True(t, progress)
	require.Zero(t, cursor.pressureBackoff, "an accepted move resets the backoff")
	require.False(t, f.pending())
}

func TestClusterDeadLetterPlainFailuresDoNotBackOff(t *testing.T) {
	b, f := newRefMoveFixture(t, clusterqueue.MachineVersionRefMove)
	stageRefSource(t, b, "source", "destination", refBodies(2, 1<<10))
	f.setErrors(clusterraft.ErrBusy, nil)
	cursor, _ := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.Zero(t, cursor.pressureBackoff)
}
