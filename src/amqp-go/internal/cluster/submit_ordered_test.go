package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// submitOrderedPublishes issues count publishes through SubmitOrdered without
// waiting for any commit, then collects every reply.
func submitOrderedPublishes(t *testing.T, n *Node, queue, prefix string, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	waits := make([]func(context.Context) ([]byte, error), count)
	for i := range waits {
		command, err := clusterqueue.EncodePublishCommand(queue, 0, clusterqueue.PublishRecord{Body: fmt.Appendf(nil, "%s%02d", prefix, i)})
		require.NoError(t, err)
		waits[i], err = n.SubmitOrdered(ctx, queue, command)
		require.NoError(t, err)
		require.NotNil(t, waits[i])
	}
	for _, wait := range waits {
		body, err := wait(ctx)
		require.NoError(t, err)
		response, err := clusterqueue.DecodeResponse(body)
		require.NoError(t, err)
		require.NoError(t, response.Err())
	}
}

// SubmitOrdered returns once the leader has the entry in its log, on the leader
// or through a follower. Either way the queue holds the messages in call order.
func TestSubmitOrderedKeepsCallOrderOnLeaderAndFollower(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 128<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader, follower := c.nodes[leaderIndex], c.nodes[1-leaderIndex]
	s := openQueueSession(t, leader, "ordered")
	submitCommand(t, leader, clusterqueue.QueueCommand{Kind: clusterqueue.UpgradeMachine, MachineVersion: clusterqueue.MachineVersionIndexed})

	submitOrderedPublishes(t, leader, s.queue, "L", 16)
	submitOrderedPublishes(t, follower, s.queue, "F", 4)
	submitOrderedPublishes(t, leader, s.queue, "M", 4)

	var want [][]byte
	for _, group := range []struct {
		prefix string
		count  int
	}{{"L", 16}, {"F", 4}, {"M", 4}} {
		for i := range group.count {
			want = append(want, fmt.Appendf(nil, "%s%02d", group.prefix, i))
		}
	}
	require.Equal(t, want, s.consume(leader, len(want)))
}

// A follower's wait honours its context: with a dead context the wait returns
// ErrUncertain at once, and the entry the leader already accepted still commits.
func TestSubmitOrderedFollowerWaitHonoursContext(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 128<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader, follower := c.nodes[leaderIndex], c.nodes[1-leaderIndex]
	s := openQueueSession(t, leader, "resolved")
	command, err := clusterqueue.EncodePublishCommand(s.queue, 0, clusterqueue.PublishRecord{Body: []byte("x")})
	require.NoError(t, err)
	wait, err := follower.SubmitOrdered(context.Background(), s.queue, command)
	require.NoError(t, err)
	dead, cancel := context.WithCancel(context.Background())
	cancel()
	started := time.Now()
	_, err = wait(dead)
	require.ErrorIs(t, err, ErrUncertain)
	require.Less(t, time.Since(started), time.Second)
	require.Equal(t, [][]byte{[]byte("x")}, s.consume(leader, 1))
}

func TestSubmitOrderedRefusesBeforeTheLog(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 128<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leader := c.nodes[c.leader()]
	wait, err := leader.SubmitOrdered(context.Background(), "big", make([]byte, maxEntryBytes))
	require.ErrorIs(t, err, clusterraft.ErrTooLarge)
	require.Nil(t, wait)
}

func TestOrderedReplyError(t *testing.T) {
	require.ErrorIs(t, orderedReplyError(reply{code: busy}), clusterraft.ErrBusy)
	require.ErrorIs(t, orderedReplyError(reply{code: busy}), ErrUnavailable)
	require.ErrorIs(t, orderedReplyError(reply{code: quotaPressure}), clusterraft.ErrQuotaPressure)
	require.ErrorIs(t, orderedReplyError(reply{code: quotaPressure}), ErrUnavailable)
	require.ErrorIs(t, orderedReplyError(reply{code: oversize}), clusterraft.ErrTooLarge)
	require.ErrorIs(t, orderedReplyError(reply{code: redirect}), ErrUnavailable)
	require.ErrorIs(t, orderedReplyError(reply{code: uncertain}), ErrUncertain)
}

// A command the node answers without proposing (assignments are disabled) comes
// back as an already-resolved wait, as the synchronous route returns it.
func TestSubmitOrderedAnswersRefusedCommandWithoutProposing(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 128<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leader := c.nodes[c.leader()]
	wait, err := leader.SubmitOrdered(context.Background(), "q", []byte{2, 0, 0})
	require.NoError(t, err)
	body, err := wait(context.Background())
	require.NoError(t, err)
	require.True(t, bytes.Equal(clusterqueue.InvalidCommandReply(), body))
}

// With no quorum the leader still accepts the entry into its log, so
// SubmitOrdered succeeds, but the commit never arrives: wait reports
// ErrUncertain, not a refusal that would let the caller resend.
func TestSubmitOrderedWaitIsUncertainWithoutQuorum(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 128<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader := c.nodes[leaderIndex]
	s := openQueueSession(t, leader, "noquorum")
	c.stop(1 - leaderIndex)
	command, err := clusterqueue.EncodePublishCommand(s.queue, 0, clusterqueue.PublishRecord{Body: []byte("x")})
	require.NoError(t, err)
	wait, err := leader.SubmitOrdered(context.Background(), s.queue, command)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err = wait(ctx)
	require.True(t, errors.Is(err, ErrUncertain), "got %v", err)
}

// applyGate holds the apply of any command carrying a held- body while enabled,
// so it can commit in the log but not answer.
type applyGate struct {
	enabled atomic.Bool
	release chan struct{}
}

func (g *applyGate) hold(data []byte) {
	if g.enabled.Load() && bytes.Contains(data, []byte("held-")) {
		<-g.release
	}
}

type gatedQueueMachine struct {
	queueMachine
	gate *applyGate
}

func (m gatedQueueMachine) Apply(data []byte) []byte {
	m.gate.hold(data)
	return m.queueMachine.Apply(data)
}

func (m gatedQueueMachine) ApplyCommitted(data []byte, wantReply bool) ([]byte, error) {
	m.gate.hold(data)
	return m.queueMachine.ApplyCommitted(data, wantReply)
}

func (m gatedQueueMachine) ApplyJournaled(data []byte, wantReply bool, source io.ReaderAt) ([]byte, error) {
	m.gate.hold(data)
	return m.queueMachine.ApplyJournaled(data, wantReply, source)
}

func (m gatedQueueMachine) ApplyJournaledReply(data []byte, wantReply bool, source io.ReaderAt) ([]byte, func() ([]byte, error), error) {
	m.gate.hold(data)
	return m.queueMachine.ApplyJournaledReply(data, wantReply, source)
}

// On a three-node cluster a follower's SubmitOrdered streams to the leader:
// both submits are accepted into the leader's log while the first one's commit
// is held, so neither wait has answered, and the queue then holds them in
// submit order.
func TestSubmitOrderedFollowerStreamsThroughLeaderBeforeCommit(t *testing.T) {
	c := newQueueCluster(t, 3, 3, 128<<20)
	gate := &applyGate{release: make(chan struct{})}
	for i := range c.cfgs {
		inner := c.cfgs[i].NewMachine
		c.cfgs[i].NewMachine = func(id uint64) clusterraft.Machine {
			return gatedQueueMachine{queueMachine: inner(id).(queueMachine), gate: gate}
		}
	}
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader, follower := c.nodes[leaderIndex], c.nodes[(leaderIndex+1)%3]
	s := openQueueSession(t, leader, "streamed")
	require.NotEqual(t, leader.cfg.Peer.ID, follower.cfg.Peer.ID)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	publish := func(body string) []byte {
		command, err := clusterqueue.EncodePublishCommand(s.queue, 0, clusterqueue.PublishRecord{Body: []byte(body)})
		require.NoError(t, err)
		return command
	}
	gate.enabled.Store(true)
	released := false
	release := func() {
		if !released {
			released = true
			gate.enabled.Store(false)
			close(gate.release)
		}
	}
	defer release()

	type accepted struct {
		wait func(context.Context) ([]byte, error)
		err  error
	}
	issued := make(chan accepted, 2)
	go func() {
		for _, body := range []string{"held-first", "held-second"} {
			wait, err := follower.SubmitOrdered(ctx, s.queue, publish(body))
			issued <- accepted{wait, err}
		}
	}()
	var waits []func(context.Context) ([]byte, error)
	for range 2 {
		select {
		case a := <-issued:
			require.NoError(t, a.err)
			require.NotNil(t, a.wait)
			waits = append(waits, a.wait)
		case <-time.After(10 * time.Second):
			t.Fatal("SubmitOrdered waited for the held commit instead of returning once the leader accepted the entry")
		}
	}
	results := make(chan error, 2)
	for _, wait := range waits {
		go func() {
			body, err := wait(ctx)
			if err == nil {
				response, decodeErr := clusterqueue.DecodeResponse(body)
				if err = decodeErr; err == nil {
					err = response.Err()
				}
			}
			results <- err
		}()
	}
	select {
	case err := <-results:
		t.Fatalf("a wait answered while the commit was held: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	release()
	for range 2 {
		require.NoError(t, <-results)
	}
	require.Equal(t, [][]byte{[]byte("held-first"), []byte("held-second")}, s.consume(leader, 2))
}
