package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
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
	c := newQueueCluster(t, 2, 2, 256<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader, follower := c.nodes[leaderIndex], c.nodes[1-leaderIndex]
	s := openQueueSession(t, leader, "ordered")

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

// preferredLeader waits until every node votes in the group and its leader is
// the preferred voter, the one reconcile hands leadership to. A leader picked
// before that can lose the group to a transfer mid-test, leaving the test's
// follower to submit locally.
func preferredLeader(t *testing.T, c *queueCluster, group uint64) int {
	t.Helper()
	found := -1
	require.Eventually(t, func() bool {
		for i, n := range c.nodes {
			g := n.group(group)
			if g == nil {
				continue
			}
			st := g.Status()
			wanted := desiredMembers(n.view(), group)
			if st.Leader == n.cfg.Peer.ID && len(st.Voters) == len(c.nodes) && len(wanted) == len(c.nodes) && wanted[0] == n.cfg.Peer.ID {
				found = i
				return true
			}
		}
		return false
	}, 30*time.Second, 10*time.Millisecond, "group %d never settled on its preferred leader", group)
	return found
}

// holdCommits holds every commit: each node but the leader drops the appends
// that carry entries (dropAppends) and still answers heartbeats, so the leader
// keeps its term but has no quorum for a new entry. The returned release, also
// run at cleanup, lets the appends through.
func holdCommits(t *testing.T, c *queueCluster, leader *Node) (release func()) {
	t.Helper()
	hold := func(on bool) {
		for _, n := range c.nodes {
			if n != leader {
				n.dropAppends.Store(on)
			}
		}
	}
	hold(true)
	release = sync.OnceFunc(func() { hold(false) })
	t.Cleanup(release)
	return release
}

// A follower's wait honours its context: with the commit held, so the wait has
// nothing else to end it, a dead context ends it with ErrUncertain, and the
// entry the leader already accepted still commits.
func TestSubmitOrderedFollowerWaitHonoursContext(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 256<<20)
	for i := range c.nodes {
		// The leader's handler ends a held stream at the peer timeout; an hour
		// leaves the wait's own context as the only thing that can end it.
		c.cfgs[i].peerTimeout = time.Hour
		c.start(i)
	}
	leaderIndex := preferredLeader(t, c, groupFor("resolved", 1))
	leader, follower := c.nodes[leaderIndex], c.nodes[1-leaderIndex]
	s := openQueueSession(t, leader, "resolved")
	release := holdCommits(t, c, leader)
	command, err := clusterqueue.EncodePublishCommand(s.queue, 0, clusterqueue.PublishRecord{Body: []byte("x")})
	require.NoError(t, err)
	wait, err := follower.SubmitOrdered(context.Background(), s.queue, command)
	require.NoError(t, err)
	dead, cancel := context.WithCancel(context.Background())
	cancel()
	answered := make(chan error, 1)
	go func() {
		_, err := wait(dead)
		answered <- err
	}()
	select {
	case err := <-answered:
		require.ErrorIs(t, err, ErrUncertain)
	case <-time.After(10 * time.Second):
		t.Fatal("the wait ignored its dead context and waited for the held commit")
	}
	release()
	require.Equal(t, [][]byte{[]byte("x")}, s.consume(leader, 1))
}

func TestSubmitOrderedRefusesBeforeTheLog(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 256<<20)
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
	c := newQueueCluster(t, 2, 2, 256<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leader := c.nodes[c.leader()]
	wait, err := leader.SubmitOrdered(context.Background(), "q", []byte{5, 19 /* retired kind */, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	require.NoError(t, err)
	body, err := wait(context.Background())
	require.NoError(t, err)
	require.True(t, bytes.Equal(clusterqueue.InvalidCommandReply(), body))
}

// With no quorum the leader still accepts the entry into its log, so
// SubmitOrdered succeeds, but the commit never arrives: wait reports
// ErrUncertain, not a refusal that would let the caller resend.
func TestSubmitOrderedWaitIsUncertainWithoutQuorum(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 256<<20)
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

// On a three-node cluster a follower's SubmitOrdered streams to the leader:
// both submits are accepted into the leader's log while neither can commit,
// both waits then answer with the commit, and the queue holds them in submit
// order. The commit is held where it is decided: both followers drop the
// appends that carry entries but answer heartbeats, so the leader keeps its
// term without a quorum for them. Holding the apply instead holds the group lock, and
// whether the second submit is accepted then depends on it reaching the
// leader before the first one commits.
func TestSubmitOrderedFollowerStreamsThroughLeaderBeforeCommit(t *testing.T) {
	c := newQueueCluster(t, 3, 3, 256<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := preferredLeader(t, c, groupFor("streamed", 1))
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
	group := groupFor(s.queue, 1)
	release := holdCommits(t, c, leader)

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
	// Both waits are outstanding across the held commit. A wait cannot hold a
	// committed reply before the commit, so one that answers early answers
	// something else, which the checks after the release refuse.
	type answer struct {
		body []byte
		err  error
	}
	answers := make([]chan answer, len(waits))
	for i, wait := range waits {
		answers[i] = make(chan answer, 1)
		go func() {
			body, err := wait(ctx)
			answers[i] <- answer{body, err}
		}()
	}
	// The leader holds both entries durably and neither is committed: the
	// follower returned before the commit.
	require.Eventually(t, func() bool {
		status := leader.group(group).Status()
		return status.Progress[leader.cfg.Peer.ID].Match >= status.Commit+2
	}, 10*time.Second, time.Millisecond, "the leader never held both entries uncommitted")

	release()
	for i := range answers {
		a := <-answers[i]
		require.NoError(t, a.err, "wait %d", i)
		response, err := clusterqueue.DecodeResponse(a.body)
		require.NoError(t, err)
		require.NoError(t, response.Err(), "wait %d", i)
	}
	require.Equal(t, [][]byte{[]byte("held-first"), []byte("held-second")}, s.consume(leader, 2))
}
