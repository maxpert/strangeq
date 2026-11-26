package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

const (
	lendSource = "source"
	lendDLQ    = "dlq"
	// lendCustodian is the shard of the source queue: the worker under test.
	lendCustodian = 1
	// lendBorrower is the shard of the dead-letter queue.
	lendBorrower = 2
)

// lendShard places a queue: "dlqb..." is on shard 3, "dlq..." on shard 2, and
// everything else, exchanges included, on the custodian's shard 1.
func lendShard(name string) uint64 {
	switch {
	case strings.HasPrefix(name, "dlqb"):
		return 3
	case strings.HasPrefix(name, "dlq"):
		return lendBorrower
	}
	return lendCustodian
}

// lendFixture is two real version 3 machines: the custodian S (shard 1, the
// source queue and the worker under test) and the borrower D (shards 2 and 3,
// the dead-letter queues). Cross-shard commands reach D through Submit and
// borrowed bodies are read from S through QueryShard. Every command is counted
// and can be refused, lost or answered by hand.
type lendFixture struct {
	mu   sync.Mutex
	s, d *deadLetterWorkerFixture

	copyErr    func(queue string) error
	lend26Err  error
	lend26Fail int
	lend26Lost bool
	lend26Resp []byte
	// copyResp, when set, answers every copy command by hand.
	copyResp   []byte
	dropLend   bool
	lostLend   bool
	stalePage  []byte
	beforeLend func([]clusterqueue.DeadLetterUpdate)
	queryErr   error
	// onLend26, when set, runs as each kind 26 arrives, before it applies.
	onLend26 func(queue string)

	kinds         map[uint64]map[clusterqueue.QueueCommandKind]int
	fences        map[uint64]int
	authOnly      map[uint64]int
	commits       [][]clusterqueue.DeadLetterUpdate
	records26     []int
	incarnation26 []clusterqueue.QueueID
	copiesApplied int
}

func (f *lendFixture) machine(shard uint64) *deadLetterWorkerFixture {
	if shard == lendCustodian {
		return f.s
	}
	return f.d
}

func (f *lendFixture) WorkShard(name string) uint64 { return lendShard(name) }
func (*lendFixture) LocalWorkShards(func(clusterraft.Machine) bool) []uint64 {
	return []uint64{lendCustodian}
}

func (f *lendFixture) ReadLocalWork(ctx context.Context, shard uint64, capture func(clusterraft.Machine) (func() ([]byte, error), int, error)) ([]byte, error) {
	f.mu.Lock()
	stale := f.stalePage
	if shard == lendCustodian {
		f.stalePage = nil
	}
	f.mu.Unlock()
	if stale != nil && shard == lendCustodian {
		return stale, nil
	}
	return f.machine(shard).ReadLocalWork(ctx, shard, capture)
}

func (f *lendFixture) note(shard uint64, command clusterqueue.QueueCommand) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.kinds[shard] == nil {
		f.kinds[shard] = map[clusterqueue.QueueCommandKind]int{}
	}
	f.kinds[shard][command.Kind]++
	if command.DeadLetterUpdates != nil {
		updates := append([]clusterqueue.DeadLetterUpdate(nil), *command.DeadLetterUpdates...)
		if shard == lendCustodian {
			f.commits = append(f.commits, updates)
		}
		authOnly := true
		for _, update := range updates {
			authOnly = authOnly && update.Authorize != ""
		}
		if authOnly {
			if f.authOnly == nil {
				f.authOnly = map[uint64]int{}
			}
			f.authOnly[shard]++
		}
		for _, update := range updates {
			if update.Lend != "" {
				f.fences[shard]++
				break
			}
		}
	}
}

func (f *lendFixture) SubmitLocalWork(ctx context.Context, shard uint64, data []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil {
		return nil, err
	}
	f.note(shard, command)
	if command.DeadLetterUpdates != nil {
		fences := false
		for _, update := range *command.DeadLetterUpdates {
			fences = fences || update.Lend != ""
		}
		f.mu.Lock()
		before, drop, lost := f.beforeLend, f.dropLend && fences, f.lostLend && fences
		if drop {
			f.dropLend = false
		}
		if lost {
			f.lostLend = false
		}
		f.mu.Unlock()
		if before != nil && fences {
			before(*command.DeadLetterUpdates)
		}
		if drop {
			return nil, errors.New("lend commit lost before it applied")
		}
		if lost {
			if _, err := f.machine(shard).SubmitLocalWork(ctx, shard, data); err != nil {
				return nil, err
			}
			return nil, errors.New("lend applied but its reply was lost")
		}
	}
	return f.machine(shard).SubmitLocalWork(ctx, shard, data)
}

func (f *lendFixture) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	shard := lendShard(key)
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil {
		return f.machine(shard).Submit(ctx, key, data)
	}
	f.note(shard, command)
	f.mu.Lock()
	if hook := f.onLend26; hook != nil && command.Kind == clusterqueue.PublishBorrowedDeadLetters {
		f.mu.Unlock()
		hook(command.Queue)
		f.mu.Lock()
	}
	var refuse error
	switch command.Kind {
	case clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch:
		if f.copyErr != nil {
			refuse = f.copyErr(command.Queue)
		}
		if refuse == nil && f.copyResp != nil {
			resp := f.copyResp
			f.mu.Unlock()
			return resp, nil
		}
		if refuse == nil {
			f.copiesApplied++
		}
	case clusterqueue.PublishBorrowedDeadLetters:
		f.records26 = append(f.records26, borrowedRecordCount(command.Body))
		f.incarnation26 = append(f.incarnation26, command.Incarnation)
		refuse = f.lend26Err
		if refuse == nil && f.lend26Fail > 0 {
			f.lend26Fail--
			refuse = errors.New("kind 26 did not reach the destination")
		}
		if refuse == nil && f.lend26Resp != nil {
			resp := f.lend26Resp
			f.mu.Unlock()
			return resp, nil
		}
		if refuse == nil && f.lend26Lost {
			f.lend26Lost = false
			f.mu.Unlock()
			if _, err := f.machine(shard).Submit(ctx, key, data); err != nil {
				return nil, err
			}
			return nil, errors.New("kind 26 applied but its reply was lost")
		}
	}
	f.mu.Unlock()
	if refuse != nil {
		return nil, refuse
	}
	return f.machine(shard).Submit(ctx, key, data)
}

func (f *lendFixture) Query(ctx context.Context, key string, data []byte) ([]byte, error) {
	return f.machine(lendShard(key)).Query(ctx, key, data)
}

func (f *lendFixture) QueryShard(_ context.Context, id uint64, data []byte) ([]byte, error) {
	f.mu.Lock()
	queryErr := f.queryErr
	f.mu.Unlock()
	if queryErr != nil {
		return nil, queryErr
	}
	m := f.machine(id)
	m.localClusterMachine.mu.Lock()
	defer m.localClusterMachine.mu.Unlock()
	capture, _, err := m.machine.CaptureBorrowedBodies(data)
	if err != nil {
		return nil, err
	}
	return capture()
}

func (f *lendFixture) ReadBorrowedBodiesLocal(context.Context, uint64, []byte) ([]byte, error) {
	return nil, cluster.ErrUnavailable
}

func borrowedRecordCount(body []byte) int {
	count := 0
	for len(body) >= 4 {
		size := int(binary.BigEndian.Uint32(body))
		if size > len(body)-4 {
			break
		}
		body = body[4+size:]
		count++
	}
	return count
}

func (f *lendFixture) count(shard uint64, kinds ...clusterqueue.QueueCommandKind) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, kind := range kinds {
		total += f.kinds[shard][kind]
	}
	return total
}

// kind26 is the number of borrowed-publish commands sent to the borrower.
func (f *lendFixture) kind26() int {
	return f.count(lendBorrower, clusterqueue.PublishBorrowedDeadLetters) +
		f.count(3, clusterqueue.PublishBorrowedDeadLetters)
}

// copyCommands counts the copy commands that reached a destination, refused or not.
func (f *lendFixture) copyCommands() int {
	return f.count(lendBorrower, clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch) +
		f.count(3, clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch) +
		f.count(lendCustodian, clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch)
}

// authorizeOnlyRounds counts the commits on shard whose updates are all
// Authorize fences: journal growth that nothing frees.
func (f *lendFixture) authorizeOnlyRounds(shard uint64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.authOnly[shard]
}

func (f *lendFixture) fenceCommits(shard uint64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fences[shard]
}

func (f *lendFixture) setCopyErr(fn func(string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.copyErr = fn
}

func refuseWith(err error) func(string) error { return func(string) error { return err } }

func (f *lendFixture) pending(m *deadLetterWorkerFixture) bool {
	m.localClusterMachine.mu.Lock()
	defer m.localClusterMachine.mu.Unlock()
	return m.machine.queues.HasDeadLetters()
}

// lentAt reports whether the custodian still serves the body of dead letter id
// to queue, which holds while the entry exists and queue is in its Lent.
func (f *lendFixture) lentAt(t *testing.T, id uint64, queue string) bool {
	t.Helper()
	request, err := clusterqueue.EncodeBorrowedBodyRequest([]clusterqueue.BorrowedBodyItem{{DeadLetter: id, Queue: queue}})
	require.NoError(t, err)
	frame, err := f.QueryShard(t.Context(), lendCustodian, request)
	require.NoError(t, err)
	bodies, err := clusterqueue.DecodeBorrowedBodies(frame, 1)
	require.NoError(t, err)
	require.Len(t, bodies, 1)
	return bodies[0].Found
}

func (f *lendFixture) deadLetterIDs(t *testing.T, m *deadLetterWorkerFixture) []uint64 {
	t.Helper()
	var ids []uint64
	var after, through uint64
	for {
		m.localClusterMachine.mu.Lock()
		encode, _, _ := m.machine.queues.CaptureDeadLetterPage(after, through)
		wire, err := encode()
		m.localClusterMachine.mu.Unlock()
		require.NoError(t, err)
		page, err := clusterqueue.DecodeDeadLetterPage(wire)
		require.NoError(t, err)
		if len(page.Entries) == 0 || page.Entries[0].ID <= after {
			return ids
		}
		for _, entry := range page.Entries {
			ids = append(ids, entry.ID)
		}
		after, through = page.Entries[len(page.Entries)-1].ID, page.Through
	}
}

func (f *lendFixture) capturePage(t *testing.T) []byte {
	t.Helper()
	f.s.localClusterMachine.mu.Lock()
	defer f.s.localClusterMachine.mu.Unlock()
	encode, _, _ := f.s.machine.queues.CaptureDeadLetterPage(0, 0)
	wire, err := encode()
	require.NoError(t, err)
	return wire
}

func (f *lendFixture) update(t *testing.T, m *deadLetterWorkerFixture, updates ...clusterqueue.DeadLetterUpdate) uint64 {
	t.Helper()
	return submitClusterDeadLetterUpdates(t.Context(), m, 1, updates)
}

type lendOptions struct {
	version uint8
	// next gives the dead-letter queue a policy into queue "next" on the
	// custodian's shard, for second generation dead letters.
	next bool
	// exchange routes the source through a direct exchange of that name.
	exchange string
}

// newLendRig stages one rejected message per body at the custodian, bound for
// the dead-letter queue on the borrower's shard.
func newLendRig(t *testing.T, options lendOptions, bodies [][]byte) (*ClusterBroker, *lendFixture) {
	t.Helper()
	if options.version == 0 {
		options.version = clusterqueue.MachineVersionCrossLend
	}
	f := &lendFixture{
		s: &deadLetterWorkerFixture{}, d: &deadLetterWorkerFixture{},
		kinds: map[uint64]map[clusterqueue.QueueCommandKind]int{}, fences: map[uint64]int{},
	}
	b := NewClusterBroker(f)
	upgrade, err := clusterqueue.EncodeUpgradeMachine(options.version)
	require.NoError(t, err)
	for _, m := range []*deadLetterWorkerFixture{f.s, f.d} {
		_, err = m.Submit(t.Context(), "", upgrade)
		require.NoError(t, err)
	}
	sourcePolicy := refPolicy(lendDLQ)
	if options.exchange != "" {
		sourcePolicy = refPolicy("k")
		sourcePolicy["x-dead-letter-exchange"] = options.exchange
		require.NoError(t, b.DeclareExchange(options.exchange, "direct", true, false, false, nil))
	}
	var dlqPolicy map[string]interface{}
	if options.next {
		dlqPolicy = refPolicy("next")
		_, err = b.DeclareQueue("next", true, false, false, nil)
		require.NoError(t, err)
	}
	_, err = b.DeclareQueue(lendDLQ, true, false, false, dlqPolicy)
	require.NoError(t, err)
	if options.exchange != "" {
		require.NoError(t, b.BindQueue(lendDLQ, options.exchange, "k", nil))
	}
	_, err = b.DeclareQueue(lendSource, true, false, false, sourcePolicy)
	require.NoError(t, err)
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	for _, body := range bodies {
		require.NoError(t, b.PublishMessage("", lendSource, &protocol.Message{Body: body, MessageID: "m"}))
		_, tag, _, err := b.GetMessageForGetOwned(lendSource, false, "reader")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))
	}
	return b, f
}

func (f *lendFixture) advance(t *testing.T, b *ClusterBroker, shard uint64, cursor deadLetterCursor) (deadLetterCursor, bool) {
	t.Helper()
	return b.advanceClusterDeadLetter(t.Context(), f, shard, cursor)
}

// armed runs the first round with every copy refused for pressure and checks
// that it opened the lend window for the borrower's shard.
func (f *lendFixture) armed(t *testing.T, b *ClusterBroker) deadLetterCursor {
	t.Helper()
	f.setCopyErr(refuseWith(clusterraft.ErrQuotaPressure))
	cursor, progress := f.advance(t, b, lendCustodian, deadLetterCursor{})
	require.True(t, progress, "the plan commit is progress")
	require.True(t, cursor.lendUntil[lendBorrower].After(time.Now()), "a refused copy arms the lend window")
	return cursor
}

// drain runs rounds until the custodian has nothing pending, and returns the
// cursor.
func (f *lendFixture) drain(t *testing.T, b *ClusterBroker, cursor deadLetterCursor, rounds int) deadLetterCursor {
	t.Helper()
	for range rounds {
		if !f.pending(f.s) && len(cursor.receipts) == 0 {
			return cursor
		}
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
	}
	require.False(t, f.pending(f.s), "the worker should finish within %d rounds", rounds)
	return cursor
}

// consume reads every ready message of the dead-letter queue through the
// broker, which resolves lent bodies from the custodian, and acks them.
func consume(t *testing.T, b *ClusterBroker, queue string, count int) [][]byte {
	t.Helper()
	var bodies [][]byte
	for range count {
		message, tag, _, err := b.GetMessageForGetOwned(queue, false, "consumer")
		require.NoError(t, err)
		require.NotNil(t, message, "the queue holds %d messages", count)
		bodies = append(bodies, message.Body)
		require.NoError(t, b.AcknowledgeGetDelivery(tag))
	}
	return bodies
}

func readyOf(t *testing.T, b *ClusterBroker, queue string) uint64 {
	t.Helper()
	info, err := b.describe(t.Context(), queue)
	require.NoError(t, err)
	return info.Ready
}

func TestClusterDeadLetterLendsCrossShardUnderPressure(t *testing.T) {
	const n = 5
	bodies := refBodies(n, 40<<10)
	b, f := newLendRig(t, lendOptions{}, bodies)
	ids := f.deadLetterIDs(t, f.s)
	require.Len(t, ids, n)

	cursor := f.armed(t, b)
	require.Zero(t, f.kind26(), "the refusing round only arms the window")
	require.Zero(t, cursor.backoffWait, "an arming round doesn't back off")
	require.Zero(t, cursor.pressureBackoff, "a lendable copy leaves the pressure backoff alone")

	cursor, progress := f.advance(t, b, lendCustodian, cursor)
	require.True(t, progress)
	require.Equal(t, 1, f.kind26(), "one batch of borrowed records")
	require.Equal(t, []int{n}, f.records26)
	require.Len(t, cursor.receipts, n)
	require.EqualValues(t, n, b.DeadLetterLends())

	cursor, progress = f.advance(t, b, lendCustodian, cursor)
	require.True(t, progress)
	require.Empty(t, cursor.receipts)
	require.False(t, f.pending(f.s), "every destination is confirmed, so the entries are parked")
	for _, id := range ids {
		require.True(t, f.lentAt(t, id, lendDLQ), "the custodian keeps the body for the borrower")
	}
	require.Zero(t, f.copiesApplied, "no copy was applied")
	require.EqualValues(t, n, readyOf(t, b, lendDLQ))
	require.Equal(t, bodies, consume(t, b, lendDLQ, n), "borrowed deliveries carry the original bodies in order")
}

func TestClusterDeadLetterNoLendOnPlainBusy(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, refBodies(3, 1<<10))
	f.setCopyErr(refuseWith(clusterraft.ErrBusy))
	var cursor deadLetterCursor
	for range 4 {
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
	}
	require.Empty(t, cursor.lendUntil, "only journal pressure opens the lend window")
	require.Zero(t, f.kind26())
	require.Zero(t, f.fenceCommits(lendCustodian))
	require.Positive(t, f.copyCommands(), "the worker keeps copying")
	require.True(t, f.pending(f.s))
}

func TestClusterDeadLetterNoLendBelowVersion3(t *testing.T) {
	b, f := newLendRig(t, lendOptions{version: clusterqueue.MachineVersionRefMove}, refBodies(3, 1<<10))
	f.setCopyErr(refuseWith(clusterraft.ErrQuotaPressure))
	var cursor deadLetterCursor
	for range 4 {
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
	}
	require.Empty(t, cursor.lendUntil, "a shard below version 3 never lends")
	require.Zero(t, f.kind26())
	require.Zero(t, f.fenceCommits(lendCustodian))
	require.True(t, f.pending(f.s), "the worker keeps today's safe stall")
}

func TestClusterDeadLetterLentUnconfirmedResendsWithoutCopy(t *testing.T) {
	const n = 3
	bodies := refBodies(n, 4<<10)
	b, f := newLendRig(t, lendOptions{}, bodies)
	cursor := f.armed(t, b)
	f.lend26Err = errors.New("destination unreachable")
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.Equal(t, 1, f.kind26())
	require.Empty(t, cursor.receipts, "the send failed, so nothing is confirmed")
	require.Zero(t, b.DeadLetterLends())
	copies := f.copyCommands()

	// The window has closed and copies would now be accepted, but every
	// destination is lent and unconfirmed, so only kind 26 may follow.
	f.lend26Err = nil
	f.setCopyErr(nil)
	cursor.lendUntil = nil
	cursor = f.drain(t, b, cursor, 6)
	require.Equal(t, copies, f.copyCommands(), "a lent destination is never copied")
	require.Zero(t, f.copiesApplied)
	require.Equal(t, 2, f.kind26(), "one resend")
	require.EqualValues(t, n, b.DeadLetterLends())
	require.EqualValues(t, n, readyOf(t, b, lendDLQ))
	require.Equal(t, bodies, consume(t, b, lendDLQ, n))
}

func TestClusterDeadLetterLendUntilExpires(t *testing.T) {
	const n = 2
	b, f := newLendRig(t, lendOptions{}, refBodies(n, 4<<10))
	cursor := f.armed(t, b)
	until := time.Until(cursor.lendUntil[lendBorrower])
	require.Greater(t, until, 500*time.Millisecond)
	require.LessOrEqual(t, until, time.Second, "the window is one second")

	// Once it has expired the destination takes copies again.
	cursor.lendUntil[lendBorrower] = time.Now().Add(-time.Millisecond)
	f.setCopyErr(nil)
	cursor = f.drain(t, b, cursor, 6)
	require.Zero(t, f.kind26())
	require.Zero(t, f.fenceCommits(lendCustodian))
	require.Positive(t, f.copiesApplied)
	require.EqualValues(t, n, readyOf(t, b, lendDLQ))
}

func TestClusterDeadLetterBorrowedSourceCopiesOnly(t *testing.T) {
	bodies := refBodies(1, 4<<10)
	b, f := newLendRig(t, lendOptions{next: true}, bodies)
	f.drain(t, b, f.armed(t, b), 6)
	require.Equal(t, 1, f.kind26())

	// Reject the borrowed message. Its dead letter at the borrower has a
	// borrowed source, so it can only be copied.
	message, tag, _, err := b.GetMessageForGetOwned(lendDLQ, false, "second")
	require.NoError(t, err)
	require.Equal(t, bodies[0], message.Body)
	require.NoError(t, b.NackGetDelivery(tag, false))
	t.Cleanup(func() { b.RequeueGetDeliveries("second") })
	require.True(t, f.pending(f.d))

	fences, kind26 := f.fenceCommits(lendBorrower), f.kind26()
	f.setCopyErr(refuseWith(clusterraft.ErrQuotaPressure))
	var second deadLetterCursor
	for range 3 {
		second, _ = f.advance(t, b, lendBorrower, second)
	}
	require.Equal(t, fences, f.fenceCommits(lendBorrower), "no Lend for a borrowed source")
	require.Equal(t, kind26, f.kind26(), "no kind 26 for a borrowed source")
	require.Zero(t, f.count(lendBorrower, clusterqueue.MoveDeadLetterRefs), "no by-reference move either")
	require.Positive(t, f.count(lendCustodian, clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch),
		"the resolved body is copied, and refused")
	require.True(t, f.pending(f.d), "under pressure it waits")

	f.setCopyErr(nil)
	second.lendUntil = nil
	for range 4 {
		second, _ = f.advance(t, b, lendBorrower, second)
	}
	require.False(t, f.pending(f.d))
	require.EqualValues(t, 1, readyOf(t, b, "next"))
	require.Equal(t, bodies, consume(t, b, "next", 1), "the copy carries the resolved body")
	require.True(t, f.d.machine.queues.HasBorrowReleases(), "completing it queues the borrow's release")
}

func TestClusterDeadLetterLendRefusedByPressureBacksOff(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, refBodies(2, 4<<10))
	cursor := f.armed(t, b)
	f.lend26Err = clusterraft.ErrQuotaPressure
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.Equal(t, clusterDeadLetterRetry, cursor.backoffWait, "the lend sends are refused too, so the pressure backoff applies")
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.Equal(t, 2*clusterDeadLetterRetry, cursor.backoffWait)
	require.Zero(t, f.copiesApplied)
}

func TestClusterDeadLetterLendUncertainOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(f *lendFixture)
	}{
		{"lend commit lost before it applied", func(f *lendFixture) { f.dropLend = true }},
		{"lend applied and its reply lost", func(f *lendFixture) { f.lostLend = true }},
		{"kind 26 never arrives", func(f *lendFixture) { f.lend26Fail = 2 }},
		{"kind 26 applied and its reply lost", func(f *lendFixture) { f.lend26Lost = true }},
		{"receipt lost before it applied", func(f *lendFixture) { f.s.lostSourceReceipt = true }},
		{"receipt applied and its reply lost", func(f *lendFixture) {
			f.s.lostSourceReceipt, f.s.commitSourceUpdate = true, true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const n = 4
			bodies := refBodies(n, 4<<10)
			b, f := newLendRig(t, lendOptions{}, bodies)
			ids := f.deadLetterIDs(t, f.s)
			cursor := f.armed(t, b)
			tc.setup(f)
			f.drain(t, b, cursor, 12)

			require.Zero(t, f.copiesApplied, "the lent entries never took a copy")
			require.EqualValues(t, n, readyOf(t, b, lendDLQ), "exactly one destination message per key")
			for _, id := range ids {
				require.True(t, f.lentAt(t, id, lendDLQ), "the custodian still holds the body of %d", id)
			}
			require.ElementsMatch(t, bodies, consume(t, b, lendDLQ, n), "no loss")
			require.Zero(t, readyOf(t, b, lendDLQ))
		})
	}
}

func TestClusterDeadLetterLendStaleWorkerSendsNoCopy(t *testing.T) {
	const n = 2
	bodies := refBodies(n, 4<<10)
	b, f := newLendRig(t, lendOptions{}, bodies)
	ids := f.deadLetterIDs(t, f.s)
	// The first worker plans, lends, and dies before it sends kind 26.
	f.armed(t, b)
	stale := f.capturePage(t)
	f.lend26Err = errors.New("worker died")
	first, _ := f.advance(t, b, lendCustodian, deadLetterCursor{lendUntil: map[uint64]time.Time{lendBorrower: time.Now().Add(time.Second)}})
	require.Equal(t, 1, f.kind26())
	require.Empty(t, first.receipts)
	for _, id := range ids {
		require.True(t, f.lentAt(t, id, lendDLQ), "the dead worker's Lend is committed")
	}

	// A new worker's first capture predates the Lend. Copies would now be
	// accepted, but the Authorize fence refuses a lent destination.
	f.lend26Err = nil
	f.setCopyErr(nil)
	f.stalePage = stale
	copies := f.copyCommands()
	fresh, _ := f.advance(t, b, lendCustodian, deadLetterCursor{})
	require.Equal(t, copies, f.copyCommands(), "the stale page sends no copy")
	require.Zero(t, f.copiesApplied)
	require.Equal(t, 1, f.kind26(), "and no kind 26: it holds no Lend fence of its own")

	// Its next page is fresh, so it finishes the lend.
	f.drain(t, b, fresh, 6)
	require.Zero(t, f.copiesApplied)
	require.EqualValues(t, n, readyOf(t, b, lendDLQ))
	for _, id := range ids {
		require.True(t, f.lentAt(t, id, lendDLQ))
	}

	// Consuming and releasing ends every lend, and the entries go.
	require.Equal(t, bodies, consume(t, b, lendDLQ, n))
	for _, id := range ids {
		require.EqualValues(t, 1, f.update(t, f.s, clusterqueue.DeadLetterUpdate{ID: id, Release: lendDLQ}))
		require.False(t, f.lentAt(t, id, lendDLQ), "the entry ends with no Lent")
	}
}

func TestClusterDeadLetterLendInPlanningRound(t *testing.T) {
	const n = 3
	bodies := refBodies(n, 4<<10)
	b, f := newLendRig(t, lendOptions{}, bodies)
	ids := f.deadLetterIDs(t, f.s)

	// A fresh entry with the window open: no Plan has been committed yet.
	cursor := deadLetterCursor{lendUntil: map[uint64]time.Time{lendBorrower: time.Now().Add(time.Second)}}
	cursor, progress := f.advance(t, b, lendCustodian, cursor)
	require.True(t, progress)
	require.Zero(t, f.copyCommands(), "an open window means no copy attempt")
	require.NotEmpty(t, f.commits)
	updates := f.commits[0]
	require.Len(t, updates, 2*n)
	for i, id := range ids {
		require.Equal(t, clusterqueue.DeadLetterUpdate{ID: id, Plan: []string{lendDLQ}}, updates[2*i], "the Plan")
		require.Equal(t, clusterqueue.DeadLetterUpdate{ID: id, Lend: lendDLQ}, updates[2*i+1], "its Lend right after it")
	}
	for _, id := range ids {
		require.True(t, f.lentAt(t, id, lendDLQ), "Lent holds the destination after the planning commit")
	}
	require.Equal(t, []int{n}, f.records26, "kind 26 follows the same round")
	require.Len(t, cursor.receipts, n)
	f.drain(t, b, cursor, 4)
	require.Equal(t, bodies, consume(t, b, lendDLQ, n))
}

func TestClusterDeadLetterLendOnlyForAppliedLends(t *testing.T) {
	const n = 3
	b, f := newLendRig(t, lendOptions{}, refBodies(n, 4<<10))
	ids := f.deadLetterIDs(t, f.s)
	// Between the capture and the commit a competing worker plans the second
	// entry for another destination, so this worker's Plan and Lend for it
	// are both refused.
	f.beforeLend = func([]clusterqueue.DeadLetterUpdate) {
		f.beforeLend = nil
		require.EqualValues(t, 1, f.update(t, f.s, clusterqueue.DeadLetterUpdate{ID: ids[1], Plan: []string{"elsewhere"}}))
	}
	cursor := deadLetterCursor{lendUntil: map[uint64]time.Time{lendBorrower: time.Now().Add(time.Second)}}
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.Equal(t, []int{n - 1}, f.records26, "kind 26 carries only the applied lends")
	require.Len(t, cursor.receipts, n-1)
	require.True(t, f.lentAt(t, ids[0], lendDLQ))
	require.False(t, f.lentAt(t, ids[1], lendDLQ), "the refused entry lent nothing")
	require.True(t, f.lentAt(t, ids[2], lendDLQ))
	require.EqualValues(t, n-1, readyOf(t, b, lendDLQ))
}

func TestClusterDeadLetterLentDestinationDeletedSelfReleases(t *testing.T) {
	for _, tc := range []struct {
		name     string
		exchange string
		// gone removes the destination so that kind 26 can't succeed.
		gone func(t *testing.T, b *ClusterBroker)
	}{
		{"queue deleted", "", func(t *testing.T, b *ClusterBroker) {
			_, err := b.DeleteQueue(lendDLQ, false, false)
			require.NoError(t, err)
		}},
		{"queue deleted and exchange gone", "dlx", func(t *testing.T, b *ClusterBroker) {
			_, err := b.DeleteQueue(lendDLQ, false, false)
			require.NoError(t, err)
			require.NoError(t, b.DeleteExchange("dlx", false))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const n = 3
			b, f := newLendRig(t, lendOptions{exchange: tc.exchange}, refBodies(n, 4<<10))
			ids := f.deadLetterIDs(t, f.s)
			cursor := f.armed(t, b)
			f.lend26Err = errors.New("destination unreachable")
			cursor, _ = f.advance(t, b, lendCustodian, cursor)
			require.Equal(t, 1, f.kind26())
			for _, id := range ids {
				require.True(t, f.lentAt(t, id, lendDLQ))
			}

			tc.gone(t, b)
			_, err := b.DeleteQueue(lendSource, false, false)
			require.NoError(t, err)
			require.True(t, f.pending(f.s), "lent destinations survive the source's deletion")
			f.lend26Err = nil
			f.setCopyErr(nil)

			cursor, _ = f.advance(t, b, lendCustodian, cursor)
			require.Equal(t, 2, f.kind26(), "round one resends kind 26, and the queue is not found")
			require.Len(t, cursor.receipts, n, "a Release for each of its records")
			for _, receipt := range cursor.receipts {
				require.Equal(t, lendDLQ, receipt.Release)
			}
			require.Zero(t, f.incarnation26[1], "a deleted or unrouted destination is addressed by name")
			cursor, _ = f.advance(t, b, lendCustodian, cursor)
			require.Empty(t, cursor.receipts)
			require.False(t, f.pending(f.s), "the entries are gone within two rounds")
			for _, id := range ids {
				require.False(t, f.lentAt(t, id, lendDLQ), "nothing pins the body")
			}
			require.Zero(t, b.DeadLetterLends())
			require.Zero(t, f.copiesApplied)
		})
	}
}

func TestClusterDeadLetterLentDestinationNoLongerRoutedStillLends(t *testing.T) {
	const n = 2
	bodies := refBodies(n, 4<<10)
	b, f := newLendRig(t, lendOptions{exchange: "dlx"}, bodies)
	cursor := f.armed(t, b)
	f.lend26Err = errors.New("destination unreachable")
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.Equal(t, 1, f.kind26())

	// The exchange no longer routes to the queue, which still exists.
	require.NoError(t, b.UnbindQueue(lendDLQ, "dlx", "k"))
	f.lend26Err = nil
	f.setCopyErr(nil)
	cursor.lendUntil = nil
	f.drain(t, b, cursor, 6)
	require.Equal(t, 2, f.kind26())
	require.NotZero(t, f.incarnation26[0], "the routed send names the incarnation")
	require.Zero(t, f.incarnation26[1], "the resend names the queue, not an incarnation")
	require.Zero(t, f.copiesApplied)
	require.EqualValues(t, n, readyOf(t, b, lendDLQ))
	require.Equal(t, bodies, consume(t, b, lendDLQ, n))
}

func TestClusterDeadLetterLendCapacitySkip(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, refBodies(3, 4<<10))
	f.setCopyErr(refuseWith(clusterraft.ErrQuotaPressure))
	f.lend26Resp = fakeRefReply(t, clusterqueue.QueueResponse{Code: "capacity"})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runClusterDeadLetterShard(ctx, f, lendCustodian, make(chan struct{}, 1), semaphore.NewWeighted(clusterDeadLetterPayloadBudget))
	}()
	time.Sleep(5 * time.Second)
	cancel()
	<-done
	require.Positive(t, f.kind26())
	require.LessOrEqual(t, f.kind26(), 4, "a capacity reply holds the shard off, doubling")
	require.LessOrEqual(t, f.fenceCommits(lendCustodian), 4, "and no Lend fence is committed meanwhile")
	require.Zero(t, f.copiesApplied)
	require.True(t, f.pending(f.s))
}

func TestClusterDeadLetterLendHoldDoublesAndResets(t *testing.T) {
	var cursor deadLetterCursor
	now := time.Now()
	for _, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second} {
		cursor.holdLend(7, now)
		require.Equal(t, want, cursor.lendSkipUntil[7].Sub(now))
	}
	require.False(t, cursor.lendSkipped(8, now), "another shard is unaffected")
	require.True(t, cursor.lendSkipped(7, now))
	cursor.releaseLendHold(7)
	require.False(t, cursor.lendSkipped(7, now))
	cursor.holdLend(7, now)
	require.Equal(t, time.Second, cursor.lendSkipUntil[7].Sub(now), "an accepted record resets the hold")
}

func TestClusterDeadLetterLendPartialReplyResetsHold(t *testing.T) {
	// One record taken and one refused for capacity is progress: the hold
	// goes, and the taken record is confirmed.
	b, f := newLendRig(t, lendOptions{}, refBodies(2, 4<<10))
	cursor := f.armed(t, b)
	cursor.holdLend(lendBorrower, time.Now().Add(-time.Hour))
	f.lend26Resp = fakeRefReply(t, clusterqueue.QueueResponse{DeadLetterApplied: 0b01, Count: 1, Code: "capacity"})
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.Len(t, cursor.receipts, 1)
	require.Empty(t, cursor.lendSkipUntil, "an accepted record resets the hold")
	require.EqualValues(t, 1, b.DeadLetterLends())
}

func TestClusterDeadLetterLendWindowIsPerShard(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, refBodies(1, 4<<10))
	// A second source dead-letters to a queue on shard 3.
	_, err := b.DeclareQueue("dlqb", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("source-b", true, false, false, refPolicy("dlqb"))
	require.NoError(t, err)
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	require.NoError(t, b.PublishMessage("", "source-b", &protocol.Message{Body: []byte("other"), MessageID: "m"}))
	_, tag, _, err := b.GetMessageForGetOwned("source-b", false, "reader")
	require.NoError(t, err)
	require.NoError(t, b.NackGetDelivery(tag, false))

	// Only shard 2 is under pressure.
	f.setCopyErr(func(queue string) error {
		if queue == lendDLQ {
			return clusterraft.ErrQuotaPressure
		}
		return nil
	})
	cursor := f.drain(t, b, deadLetterCursor{}, 8)
	require.Equal(t, 1, f.count(lendBorrower, clusterqueue.PublishBorrowedDeadLetters), "shard 2 lent")
	require.Zero(t, f.count(3, clusterqueue.PublishBorrowedDeadLetters), "shard 3 took a copy")
	require.Equal(t, 1, f.count(3, clusterqueue.PublishDeadLetter, clusterqueue.PublishDeadLetterBatch))
	require.Contains(t, cursor.lendUntil, uint64(lendBorrower))
	require.NotContains(t, cursor.lendUntil, uint64(3))
	require.EqualValues(t, 1, readyOf(t, b, "dlqb"))
}

func TestClusterDeadLetterConfirmedLendIsNotResent(t *testing.T) {
	// One destination lends and confirms while the other stays owed, so the
	// entry keeps Remaining = [dlqb] and Lent = [dlq]. Only Remaining and Lent
	// together make a destination unconfirmed.
	b, f := newLendRig(t, lendOptions{exchange: "dlx"}, refBodies(1, 4<<10))
	ids := f.deadLetterIDs(t, f.s)
	_, err := b.DeclareQueue("dlqb", true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.BindQueue("dlqb", "dlx", "k", nil))
	f.setCopyErr(func(queue string) error {
		if queue == lendDLQ {
			return clusterraft.ErrQuotaPressure
		}
		return clusterraft.ErrBusy
	})
	var cursor deadLetterCursor
	for range 8 {
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
	}
	require.Equal(t, 1, f.kind26())
	require.EqualValues(t, 1, b.DeadLetterLends())
	require.True(t, f.lentAt(t, ids[0], lendDLQ))
	require.True(t, f.pending(f.s), "the other destination is still owed")

	fences := f.fenceCommits(lendCustodian)
	for range 4 {
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
	}
	require.Equal(t, 1, f.kind26(), "a confirmed lend is not sent again")
	require.Equal(t, fences, f.fenceCommits(lendCustodian), "nor fenced again")
}

func TestClusterDeadLetterHugeHeaderStaysOnCopyPath(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, nil)
	require.NoError(t, b.PublishMessage("", lendSource, &protocol.Message{
		Body: []byte("big header"), MessageID: "m",
		Headers: map[string]interface{}{"pad": strings.Repeat("x", 40<<10)},
	}))
	_, tag, _, err := b.GetMessageForGetOwned(lendSource, false, "reader")
	require.NoError(t, err)
	require.NoError(t, b.NackGetDelivery(tag, false))

	cursor := f.armed(t, b)
	for range 3 {
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
	}
	require.Zero(t, f.kind26(), "a header over 32 KiB can't be named by a borrowed envelope")
	require.Zero(t, f.fenceCommits(lendCustodian), "and no Lend is committed for it")
	require.True(t, f.pending(f.s))
}

func TestClusterDeadLetterWorkerAcksOrphanSource(t *testing.T) {
	bodies := refBodies(1, 4<<10)
	b, f := newLendRig(t, lendOptions{next: true}, bodies)
	ids := f.deadLetterIDs(t, f.s)
	require.Len(t, ids, 1)
	f.drain(t, b, f.armed(t, b), 6)
	require.Empty(t, f.deadLetterIDs(t, f.s), "the lent entry is parked")

	message, tag, _, err := b.GetMessageForGetOwned(lendDLQ, false, "second")
	require.NoError(t, err)
	require.Equal(t, bodies[0], message.Body)
	require.NoError(t, b.NackGetDelivery(tag, false))
	t.Cleanup(func() { b.RequeueGetDeliveries("second") })
	require.True(t, f.pending(f.d), "the rejected borrowed message is a pending dead letter")

	// The custodian loses the body: the loan is released behind the borrower's back.
	require.EqualValues(t, 1, f.update(t, f.s, clusterqueue.DeadLetterUpdate{ID: ids[0], Release: lendDLQ}))
	require.False(t, f.lentAt(t, ids[0], lendDLQ))

	f.setCopyErr(nil)
	var second deadLetterCursor
	for range 3 {
		second, _ = f.advance(t, b, lendBorrower, second)
	}
	require.EqualValues(t, 1, b.BorrowedOrphans(), "counted once")
	require.False(t, f.pending(f.d), "an orphan source is acked, not skipped forever")
	require.Zero(t, f.copiesApplied, "nothing was sent anywhere")
	require.Zero(t, readyOf(t, b, "next"))
	require.True(t, f.d.machine.queues.HasBorrowReleases(), "the borrow is queued for release")
}

func TestClusterDeadLetterLendOutageOfSourceReadIsNotAnOrphan(t *testing.T) {
	bodies := refBodies(1, 4<<10)
	b, f := newLendRig(t, lendOptions{next: true}, bodies)
	f.drain(t, b, f.armed(t, b), 6)
	_, tag, _, err := b.GetMessageForGetOwned(lendDLQ, false, "second")
	require.NoError(t, err)
	require.NoError(t, b.NackGetDelivery(tag, false))
	t.Cleanup(func() { b.RequeueGetDeliveries("second") })

	// A custodian without a leader answers with an error, not "not found".
	// The entry waits, is never acked and never counted.
	f.mu.Lock()
	f.queryErr = errors.New("custodian has no leader")
	f.mu.Unlock()
	var second deadLetterCursor
	for range 3 {
		second, _ = f.advance(t, b, lendBorrower, second)
	}
	require.Zero(t, b.BorrowedOrphans())
	require.True(t, f.pending(f.d))
	require.Zero(t, f.copiesApplied)
}

func TestGroupClusterDeadLetterLends(t *testing.T) {
	target := clusterTarget{Queue: "q"}
	candidate := func(id uint64, size int, to clusterTarget) deadLetterCandidate {
		return deadLetterCandidate{id: id, planIndex: int(id), lend: true, envelope: make([]byte, size), target: to}
	}
	var all []deadLetterCandidate
	for id := uint64(1); id <= 34; id++ {
		all = append(all, candidate(id, 10, target))
	}
	batches := groupClusterDeadLetterLends(all, ^uint64(0)>>1)
	require.Len(t, batches, 2, "32 records per command")
	require.Len(t, batches[0].ids, 32)
	require.Len(t, batches[1].ids, 2)

	big := []deadLetterCandidate{candidate(1, 20<<10, target), candidate(2, 20<<10, target), candidate(3, 1, clusterTarget{Queue: "other"})}
	batches = groupClusterDeadLetterLends(big, 0b110)
	require.Len(t, batches, 2, "an unapplied Lend is left out, and 32 KiB bounds a command")
	require.Equal(t, []uint64{1}, batches[0].ids)
	require.Equal(t, []uint64{2}, batches[1].ids)

	mixed := []deadLetterCandidate{{id: 1, planIndex: 0}, candidate(2, 5, target)}
	require.Len(t, groupClusterDeadLetterLends(mixed, 0b111), 1, "copy candidates are not lends")
	require.Empty(t, groupClusterDeadLetterDestinations(mixed[1:], 0b111, &lendFixture{}, 1), "and lends are not copies")
}

func TestLendEnvelopeNamesTheStoredBody(t *testing.T) {
	message := &protocol.Message{Exchange: "ex", RoutingKey: "key", Body: bytes.Repeat([]byte("p"), 5000), MessageID: "m"}
	header, err := encodeClusterMessageHeader(message)
	require.NoError(t, err)
	stored := append(bytes.Clone(header), message.Body...)
	entry := clusterqueue.DeadLetterPageEntry{DeadLetterTransfer: clusterqueue.DeadLetterTransfer{ID: 9}, Body: stored}

	envelope, ok := lendEnvelope(4, entry, header, "dlq")
	require.True(t, ok)
	_, ref, err := clusterpayload.ParseBorrowedEnvelope(envelope, clusterBorrowedMaxStored)
	require.NoError(t, err)
	require.EqualValues(t, 4, ref.Custodian)
	require.EqualValues(t, 9, ref.DeadLetter)
	require.Equal(t, "dlq", ref.Queue)
	resolved, packed, err := clusterpayload.ResolveBorrowed(envelope, stored, clusterBorrowedMaxStored)
	require.NoError(t, err)
	require.False(t, packed)
	require.Equal(t, stored, resolved)

	entry.Body = append([]byte{clusterpayload.BorrowedEnvelope}, stored[1:]...)
	_, ok = lendEnvelope(4, entry, header, "dlq")
	require.False(t, ok, "a borrowed body is never lent again")
	entry.Body = stored[:5]
	_, ok = lendEnvelope(4, entry, header, "dlq")
	require.False(t, ok, "a malformed stored header can't be lent")
	huge := append(bytes.Clone(header), make([]byte, 0)...)
	_, ok = lendEnvelope(4, clusterqueue.DeadLetterPageEntry{DeadLetterTransfer: clusterqueue.DeadLetterTransfer{ID: 9}, Body: stored}, huge, strings.Repeat("q", 300))
	require.False(t, ok, "a queue name over 255 bytes can't be named")
}

func TestLentUnconfirmedIsRemainingAndLent(t *testing.T) {
	entry := clusterqueue.DeadLetterTransfer{Remaining: []string{"a", "b", "d"}, Lent: []string{"b", "c", "d"}}
	require.Equal(t, []string{"b", "d"}, lentUnconfirmed(entry))
	require.Empty(t, lentUnconfirmed(clusterqueue.DeadLetterTransfer{Remaining: []string{"a"}}))
}

func TestAckOrphanSourceUpdates(t *testing.T) {
	updates, ack := ackOrphanSource(nil, clusterqueue.DeadLetterTransfer{ID: 3, Source: "src"})
	require.Equal(t, []clusterqueue.DeadLetterUpdate{{ID: 3, Plan: []string{"src"}}, {ID: 3, Completed: "src"}}, updates,
		"an unplanned entry is planned, then completed")
	require.Equal(t, orphanAck{proof: 0, last: 1}, ack, "the Plan proves the entry was there")
	updates, ack = ackOrphanSource([]clusterqueue.DeadLetterUpdate{{ID: 1, Completed: "x"}},
		clusterqueue.DeadLetterTransfer{ID: 4, Source: "src", Remaining: []string{"a", "b"}})
	require.Equal(t, []clusterqueue.DeadLetterUpdate{
		{ID: 1, Completed: "x"}, {ID: 4, Authorize: "a"}, {ID: 4, Completed: "a"}, {ID: 4, Completed: "b"},
	}, updates, "a planned entry is fenced by an Authorize, then completed")
	require.Equal(t, orphanAck{proof: 1, last: 3}, ack)
}

func TestClusterDeadLetterLendAcceptanceTable(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reply     clusterqueue.QueueResponse
		lends     uint64
		receipts  int
		releases  int
		heldAfter bool
	}{
		{"all applied", clusterqueue.QueueResponse{DeadLetterApplied: 0b11, Count: 2}, 2, 2, 0, false},
		{"partial capacity", clusterqueue.QueueResponse{DeadLetterApplied: 0b10, Count: 1, Code: "capacity"}, 1, 1, 0, false},
		{"bits past the batch", clusterqueue.QueueResponse{DeadLetterApplied: 0b111, Count: 3}, 0, 0, 0, false},
		{"count disagrees", clusterqueue.QueueResponse{DeadLetterApplied: 0b11, Count: 1}, 0, 0, 0, false},
		{"capacity, nothing applied", clusterqueue.QueueResponse{Code: "capacity"}, 0, 0, 0, true},
		{"incarnation changed", clusterqueue.QueueResponse{Code: "incarnation"}, 0, 0, 0, true},
		{"invalid command (version 2 destination)", clusterqueue.QueueResponse{Code: "invalid-command"}, 0, 0, 0, true},
		{"queue not found", clusterqueue.QueueResponse{Code: "not-found"}, 0, 0, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, f := newLendRig(t, lendOptions{}, refBodies(2, 4<<10))
			cursor := f.armed(t, b)
			f.lend26Resp = fakeRefReply(t, tc.reply)
			cursor, _ = f.advance(t, b, lendCustodian, cursor)
			require.Equal(t, tc.lends, b.DeadLetterLends())
			require.Len(t, cursor.receipts, tc.receipts+tc.releases)
			releases := 0
			for _, receipt := range cursor.receipts {
				if receipt.Release != "" {
					releases++
				}
			}
			require.Equal(t, tc.releases, releases)
			require.Equal(t, tc.heldAfter, cursor.lendSkipped(lendBorrower, time.Now()))
		})
	}
}

// runWorker runs the shard loop for five seconds against the fixture.
func (f *lendFixture) runWorker(b *ClusterBroker, shard uint64) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runClusterDeadLetterShard(ctx, f, shard, make(chan struct{}, 1), semaphore.NewWeighted(clusterDeadLetterPayloadBudget))
	}()
	time.Sleep(5 * time.Second)
	cancel()
	<-done
}

// A refused copy that no lend can replace must not skip the pressure
// backoff, or the worker commits an Authorize-only source entry every retry.
func TestClusterDeadLetterPressureBacksOffWhenNothingCanLend(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the worker for five seconds")
	}
	t.Run("borrowed second generation", func(t *testing.T) {
		t.Parallel()
		bodies := refBodies(1, 4<<10)
		b, f := newLendRig(t, lendOptions{next: true}, bodies)
		f.drain(t, b, f.armed(t, b), 6)
		_, tag, _, err := b.GetMessageForGetOwned(lendDLQ, false, "second")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))
		t.Cleanup(func() { b.RequeueGetDeliveries("second") })
		require.True(t, f.pending(f.d))

		f.setCopyErr(refuseWith(clusterraft.ErrQuotaPressure))
		f.runWorker(b, lendBorrower)
		rounds := f.authorizeOnlyRounds(lendBorrower)
		require.True(t, f.pending(f.d))
		require.LessOrEqual(t, rounds, 6, "Authorize-only rounds")
		require.GreaterOrEqual(t, rounds, 3, "the worker keeps trying")
		require.Zero(t, f.copiesApplied)
	})
	t.Run("header too big to name", func(t *testing.T) {
		t.Parallel()
		b, f := newLendRig(t, lendOptions{}, nil)
		require.NoError(t, b.PublishMessage("", lendSource, &protocol.Message{
			Body: []byte("big header"), MessageID: "m",
			Headers: map[string]interface{}{"pad": strings.Repeat("x", 40<<10)},
		}))
		_, tag, _, err := b.GetMessageForGetOwned(lendSource, false, "reader")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))

		f.setCopyErr(refuseWith(clusterraft.ErrQuotaPressure))
		f.runWorker(b, lendCustodian)
		rounds := f.authorizeOnlyRounds(lendCustodian)
		require.True(t, f.pending(f.s))
		require.LessOrEqual(t, rounds, 6, "Authorize-only rounds")
		require.GreaterOrEqual(t, rounds, 3, "the worker keeps trying")
		require.Zero(t, f.kind26())
	})
}

// One refused copy that a lend can replace is enough to arm the round, whatever
// else the page holds.
func TestClusterDeadLetterLendableCopyArmsBesideUnlendable(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, nil)
	require.NoError(t, b.PublishMessage("", lendSource, &protocol.Message{
		Body: []byte("big header"), MessageID: "m",
		Headers: map[string]interface{}{"pad": strings.Repeat("x", 40<<10)},
	}))
	require.NoError(t, b.PublishMessage("", lendSource, &protocol.Message{Body: bytes.Repeat([]byte("p"), 4<<10), MessageID: "m"}))
	for range 2 {
		_, tag, _, err := b.GetMessageForGetOwned(lendSource, false, "reader")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))
	}
	cursor := f.armed(t, b)
	require.Zero(t, cursor.backoffWait, "the lendable message arms the round")
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.Equal(t, []int{1}, f.records26, "and it lends at once, beside the copy of the other")
	require.EqualValues(t, 1, b.DeadLetterLends())
}

func TestClusterDeadLetterWorkerOrphanCountsOnlyRealAcks(t *testing.T) {
	for _, tc := range []struct {
		name string
		// planned plans the second generation entry before the worker sees it.
		planned bool
		// vanish removes the entry between the worker's page and its commit.
		vanish bool
		want   uint64
	}{
		{"unplanned orphan", false, false, 1},
		{"planned orphan", true, false, 1},
		{"unplanned entry gone before the commit", false, true, 0},
		{"planned entry gone before the commit", true, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, f := newLendRig(t, lendOptions{next: true}, refBodies(1, 4<<10))
			ids := f.deadLetterIDs(t, f.s)
			f.drain(t, b, f.armed(t, b), 6)
			_, tag, _, err := b.GetMessageForGetOwned(lendDLQ, false, "second")
			require.NoError(t, err)
			require.NoError(t, b.NackGetDelivery(tag, false))
			t.Cleanup(func() { b.RequeueGetDeliveries("second") })
			second := f.deadLetterIDs(t, f.d)
			require.Len(t, second, 1)
			require.EqualValues(t, 1, f.update(t, f.s, clusterqueue.DeadLetterUpdate{ID: ids[0], Release: lendDLQ}))
			if tc.planned {
				require.EqualValues(t, 1, f.update(t, f.d, clusterqueue.DeadLetterUpdate{ID: second[0], Plan: []string{lendDLQ}}))
			}
			if tc.vanish {
				// Another worker settles the entry after this page was read.
				f.d.beforeSourceUpdate = func([]clusterqueue.DeadLetterUpdate) {
					f.d.beforeSourceUpdate = nil
					updates := []clusterqueue.DeadLetterUpdate{{ID: second[0], Completed: lendDLQ}}
					if !tc.planned {
						updates = append([]clusterqueue.DeadLetterUpdate{{ID: second[0], Plan: []string{lendDLQ}}}, updates...)
					}
					require.NotZero(t, f.update(t, f.d, updates...))
				}
			}
			f.setCopyErr(nil)
			var cursor deadLetterCursor
			for range 3 {
				cursor, _ = f.advance(t, b, lendBorrower, cursor)
			}
			require.False(t, f.pending(f.d), "the entry is gone either way")
			require.Equal(t, tc.want, b.BorrowedOrphans())
		})
	}
}
