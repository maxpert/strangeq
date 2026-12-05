package server

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type faultMode int

const (
	// faultPass applies the command and returns its reply.
	faultPass faultMode = iota
	// faultApplyLoseReply applies the command, then reports an unknown outcome.
	faultApplyLoseReply
	// faultLoseBeforeApply reports an unknown outcome and keeps the bytes in late.
	faultLoseBeforeApply
	// faultBusy refuses the command before it reaches the log.
	faultBusy
	// faultRefuse answers with a definite error nobody retries.
	faultRefuse
	// faultFull answers as a full shard does, applying nothing.
	faultFull
)

// uncertainSubmitter is a ClusterSubmitter over one real queue machine whose
// calls can lose their reply, or be delayed past the caller's give-up, on
// demand. call counts from 1 across Submit and SubmitOwned.
type uncertainSubmitter struct {
	mu      sync.Mutex
	machine clusterqueue.Machine
	fault   func(call int, data []byte) faultMode
	calls   int
	applies map[int]int
	late    [][]byte
}

var (
	_ ClusterSubmitter      = (*uncertainSubmitter)(nil)
	_ clusterOwnedPublisher = (*uncertainSubmitter)(nil)
	_ clusterLocalWorkShard = (*uncertainSubmitter)(nil)
)

type clusterLocalWorkShard interface{ WorkShard(string) uint64 }

func (u *uncertainSubmitter) SupportsOwnedPublishes() bool { return false }
func (u *uncertainSubmitter) WorkShard(string) uint64      { return 1 }

func (u *uncertainSubmitter) Submit(_ context.Context, _ string, data []byte) ([]byte, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.calls++
	call := u.calls
	mode := faultPass
	if u.fault != nil {
		mode = u.fault(call, data)
	}
	switch mode {
	case faultBusy:
		return nil, clusterraft.ErrBusy
	case faultRefuse:
		return nil, clusterraft.ErrTooLarge
	case faultFull:
		return capacityFrame(), nil
	case faultLoseBeforeApply:
		u.late = append(u.late, append([]byte(nil), data...))
		return nil, fmt.Errorf("lost before apply: %w", cluster.ErrUncertain)
	}
	reply, err := u.applyLocked(call, data)
	if err != nil {
		return nil, err
	}
	if mode == faultApplyLoseReply {
		return nil, fmt.Errorf("reply lost after apply: %w", cluster.ErrUncertain)
	}
	return reply, nil
}

func (u *uncertainSubmitter) SubmitOwned(ctx context.Context, queue string, command *clusterproposal.Owned) ([]byte, error) {
	owned, err := command.Begin()
	if err != nil {
		return nil, err
	}
	defer owned.Discard()
	return u.Submit(ctx, queue, owned.Command())
}

func (u *uncertainSubmitter) applyLocked(call int, data []byte) ([]byte, error) {
	if u.applies == nil {
		u.applies = map[int]int{}
	}
	u.applies[call]++
	return u.machine.ApplyCommitted(data, true)
}

// replayLate applies every command kept by faultLoseBeforeApply, in order, as
// a late copy reaching the log after its caller gave up.
func (u *uncertainSubmitter) replayLate() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	late := u.late
	u.late = nil
	for _, data := range late {
		u.calls++
		if _, err := u.applyLocked(u.calls, data); err != nil {
			return err
		}
	}
	return nil
}

func (u *uncertainSubmitter) callCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.calls
}

func (u *uncertainSubmitter) applyCount(call int) int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.applies[call]
}

func (u *uncertainSubmitter) totalApplies() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	total := 0
	for _, n := range u.applies {
		total += n
	}
	return total
}

func (u *uncertainSubmitter) lateCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.late)
}

func TestUncertainSubmitterModes(t *testing.T) {
	const queue = "uncertain-modes"
	modes := map[int]faultMode{}
	var mu sync.Mutex
	fake := &uncertainSubmitter{fault: func(call int, _ []byte) faultMode {
		mu.Lock()
		defer mu.Unlock()
		return modes[call]
	}}
	b := NewClusterBroker(fake)
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	base := fake.callCount()
	describe := func() uint64 {
		t.Helper()
		request, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
		require.NoError(t, err)
		fake.mu.Lock()
		raw, err := fake.machine.ApplyCommitted(request, true)
		fake.mu.Unlock()
		require.NoError(t, err)
		response, err := clusterqueue.DecodeResponse(raw)
		require.NoError(t, err)
		return response.Queue.Ready
	}
	publish := func(body string) error {
		return b.PublishMessage("", queue, &protocol.Message{Body: []byte(body), MessageID: body})
	}

	require.NoError(t, publish("pass"))
	require.EqualValues(t, 1, describe())
	require.Equal(t, 1, fake.applyCount(base+1))

	modes[fake.callCount()+1] = faultApplyLoseReply
	require.ErrorIs(t, publish("applied"), cluster.ErrUncertain)
	require.EqualValues(t, 2, describe(), "apply-lose-reply stores the message")
	require.Equal(t, 1, fake.applyCount(base+2))

	modes[fake.callCount()+1] = faultLoseBeforeApply
	require.ErrorIs(t, publish("late"), cluster.ErrUncertain)
	require.EqualValues(t, 2, describe(), "lose-before-apply stores nothing")
	require.Equal(t, 1, fake.lateCount())
	require.Zero(t, fake.applyCount(base+3))

	busyCall := fake.callCount() + 1
	modes[busyCall] = faultBusy
	require.NoError(t, publish("busy"), "the gateway retries a refused-before-log publish")
	require.Zero(t, fake.applyCount(busyCall), "a busy call applies nothing")
	require.Equal(t, 1, fake.applyCount(busyCall+1), "the retry applies once")
	require.EqualValues(t, 3, describe())

	require.NoError(t, fake.replayLate())
	require.EqualValues(t, 4, describe(), "the late copy lands once replayed")
	require.Zero(t, fake.lateCount())
	require.NoError(t, fake.replayLate())
	require.EqualValues(t, 4, describe(), "replay drains the kept bytes")
}

func TestUncertainPublishConfirmsAfterFenceProvesItCommitted(t *testing.T) {
	const queue = "uncertain-confirm"
	fake := &uncertainSubmitter{}
	b := NewClusterBroker(fake)
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	fake.fault = func(_ int, data []byte) faultMode {
		if isPublish(data) {
			return faultApplyLoseReply
		}
		return faultPass
	}
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}
	conn, output := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)
	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}
	require.NoError(t, srv.processCompleteMessageWithBurst(conn, ch.ID, makeDurablePendingMessage("", queue, "one"), burst))
	require.NoError(t, burst.flush())
	_, method, _ := nextMethodFrame(t, output)
	require.EqualValues(t, protocol.BasicAck, method)
	require.EqualValues(t, 1, describeReady(t, fake, queue), "the recovered publish was stored exactly once")
}
