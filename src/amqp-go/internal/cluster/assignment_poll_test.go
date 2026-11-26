package cluster

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
)

// pushCluster starts every shard at machine version 6, the default engine.
func pushCluster(t *testing.T, size int) *queueCluster {
	t.Helper()
	c := newQueueClusterAt(t, size, size, 0, 1, clusterqueue.MachineVersionPushAssignments)
	for i := range c.nodes {
		c.start(i)
	}
	leader := c.leader()
	// Every node must know the leader, and every replica must have applied the
	// leader's version 6 upgrade, before a test counts applied entries or parks
	// a poll: a follower that doesn't know the leader answers a redirect to
	// nobody, and a late upgrade moves the applied index under a parked poll.
	want := c.nodes[leader].cfg.Peer.ID
	require.Eventually(t, func() bool {
		for _, n := range c.nodes {
			if g := n.group(1); g == nil || g.Status().Leader != want || !n.assignmentFramesAllowed(1) {
				return false
			}
		}
		return true
	}, 30*time.Second, 25*time.Millisecond)
	return c
}

// openPushSession declares queue and opens an AutoAssign consumer session
// through n. It returns the poll request for the session's first page.
func openPushSession(t *testing.T, n *Node, queue string, prefetch uint32) (clusterqueue.AssignmentRequest, *queueSession) {
	t.Helper()
	declared := submitCommand(t, n, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue})
	inc := declared.Queue.Incarnation
	submitCommand(t, n, clusterqueue.QueueCommand{
		Kind: clusterqueue.OpenQueueSession, Queue: queue, Incarnation: inc, Session: 1, Owner: "push",
		Prefetch: prefetch, Consumer: true, AutoAssign: true, Deadline: time.Now().Add(time.Hour).UnixNano(),
	})
	return clusterqueue.AssignmentRequest{
		Queue: queue, Incarnation: inc, Session: 1, Owner: "push", Limit: 32, Bytes: 1 << 20,
	}, &queueSession{t: t, queue: queue, inc: inc}
}

type pollResult struct {
	items   []clusterqueue.Delivery
	through clusterqueue.AttemptID
	depth   clusterqueue.AssignmentDepth
	err     error
	took    time.Duration
}

func startPoll(ctx context.Context, n *Node, request clusterqueue.AssignmentRequest) <-chan pollResult {
	done := make(chan pollResult, 1)
	go func() {
		start := time.Now()
		items, through, depth, err := n.PollAssignmentPage(ctx, request)
		done <- pollResult{items, through, depth, err, time.Since(start)}
	}()
	return done
}

func awaitPoll(t *testing.T, done <-chan pollResult, within time.Duration) pollResult {
	t.Helper()
	select {
	case got := <-done:
		return got
	case <-time.After(within):
		t.Fatalf("poll did not return within %v", within)
		return pollResult{}
	}
}

func requirePollParked(t *testing.T, done <-chan pollResult) {
	t.Helper()
	select {
	case got := <-done:
		t.Fatalf("poll returned while nothing was assigned: %d items, %v", len(got.items), got.err)
	case <-time.After(150 * time.Millisecond):
	}
}

func attemptsOf(items []clusterqueue.Delivery) []clusterqueue.AttemptID {
	out := make([]clusterqueue.AttemptID, len(items))
	for i, item := range items {
		out[i] = item.Attempt
	}
	return out
}

func TestPollAssignmentPageParkedBeforePublishOnOneNode(t *testing.T) {
	c := pushCluster(t, 1)
	n := c.nodes[0]
	require.False(t, n.SupportsPushAssignments(), "a lone voter keeps the claim path")
	request, session := openPushSession(t, n, "poll-one", 2)

	// The leader's once-per-term upgrade proposal can still be in flight.
	var status clusterraft.Status
	require.Eventually(t, func() bool {
		before, _, _ := n.LocalQueueShardStatus(request.Queue)
		time.Sleep(250 * time.Millisecond)
		status, _, _ = n.LocalQueueShardStatus(request.Queue)
		return before.Applied == status.Applied
	}, 10*time.Second, time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := startPoll(ctx, n, request)
	requirePollParked(t, done)
	parked, _, _ := n.LocalQueueShardStatus(request.Queue)
	require.Equal(t, status.Applied, parked.Applied, "a parked poll proposes nothing")

	session.publish(n, [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d"), []byte("e")})
	got := awaitPoll(t, done, 5*time.Second)
	require.NoError(t, got.err)
	require.Len(t, got.items, 2, "credit 2 bounds the page")
	require.Equal(t, []byte("a"), got.items[0].Body)
	require.Equal(t, []byte("b"), got.items[1].Body)
	require.Equal(t, got.items[1].Attempt, got.through)
	require.EqualValues(t, 3, got.depth.Ready, "the page carries the queue depth after assignment")
	for _, item := range got.items {
		require.False(t, item.Redelivered)
	}

	// The same cursor returns the same flights; the next cursor is idle until a settle.
	again := awaitPoll(t, startPoll(ctx, n, request), 5*time.Second)
	require.NoError(t, again.err)
	require.Equal(t, attemptsOf(got.items), attemptsOf(again.items))
	request.After = got.through
	next := startPoll(ctx, n, request)
	requirePollParked(t, next)
	ack := session.command(clusterqueue.AckMessage)
	ack.Attempt = got.items[0].Attempt
	ack.Session, ack.Owner = request.Session, request.Owner
	submitCommand(t, n, ack)
	more := awaitPoll(t, next, 5*time.Second)
	require.NoError(t, more.err)
	require.Len(t, more.items, 1, "the settle freed one credit and the machine assigned the next message")
	require.Equal(t, []byte("c"), more.items[0].Body)
	require.EqualValues(t, 2, more.depth.Ready)
}

func TestPollAssignmentPageIdleReturnsErrEmptyWithinOneAndAHalfSeconds(t *testing.T) {
	c := pushCluster(t, 1)
	request, _ := openPushSession(t, c.nodes[0], "poll-idle", 4)
	got := awaitPoll(t, startPoll(t.Context(), c.nodes[0], request), 5*time.Second)
	require.ErrorIs(t, got.err, clusterqueue.ErrEmpty)
	require.Empty(t, got.items)
	require.Equal(t, request.After, got.through)
	require.Less(t, got.took, 1500*time.Millisecond)
	require.Greater(t, got.took, 500*time.Millisecond, "an idle poll parks until the idle bound")
}

func TestPollAssignmentPagePropagatesDomainErrors(t *testing.T) {
	c := pushCluster(t, 3)
	leader := c.leader()
	request, _ := openPushSession(t, c.nodes[leader], "poll-domain", 4)
	for i, n := range c.nodes {
		t.Run(fmt.Sprintf("node%d", i+1), func(t *testing.T) {
			foreign := request
			foreign.Owner = "someone-else"
			got := awaitPoll(t, startPoll(t.Context(), n, foreign), 5*time.Second)
			require.ErrorIs(t, got.err, clusterqueue.ErrSessionOwner)
			missing := request
			missing.Queue = "poll-never-declared"
			got = awaitPoll(t, startPoll(t.Context(), n, missing), 5*time.Second)
			require.ErrorIs(t, got.err, clusterqueue.ErrQueueNotFound)
		})
	}
}

func TestPollAssignmentPageFollowerGatewayIsAnsweredByTheLeader(t *testing.T) {
	c := pushCluster(t, 3)
	leader := c.leader()
	follower := c.nodes[(leader+1)%3]
	request, session := openPushSession(t, c.nodes[leader], "poll-follower", 8)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := startPoll(ctx, follower, request)
	requirePollParked(t, done)
	session.publish(c.nodes[leader], [][]byte{[]byte("one"), []byte("two"), []byte("three")})
	got := awaitPoll(t, done, 5*time.Second)
	require.NoError(t, got.err)
	require.Len(t, got.items, 3)
	require.Equal(t, []byte("three"), got.items[2].Body)
	require.Zero(t, got.depth.Ready)
	require.Equal(t, got.items[2].Attempt, got.through)

	// A gateway on the leader itself sees the identical page.
	local := awaitPoll(t, startPoll(ctx, c.nodes[leader], request), 5*time.Second)
	require.NoError(t, local.err)
	require.Equal(t, attemptsOf(got.items), attemptsOf(local.items))
	for i := range got.items {
		require.Equal(t, got.items[i].Body, local.items[i].Body)
	}
}

func TestPollAssignmentPageLeaderTransferMidPollKeepsTheCursor(t *testing.T) {
	c := pushCluster(t, 3)
	leader := c.leader()
	gateway := c.nodes[(leader+1)%3]
	target := c.nodes[(leader+2)%3]
	request, session := openPushSession(t, c.nodes[leader], "poll-transfer", 16)
	session.publish(c.nodes[leader], [][]byte{[]byte("m1"), []byte("m2"), []byte("m3")})

	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	// pollSame re-polls the same cursor through refusals, as a gateway does.
	pollSame := func(request clusterqueue.AssignmentRequest) pollResult {
		t.Helper()
		for {
			got := awaitPoll(t, startPoll(ctx, gateway, request), 20*time.Second)
			if got.err == nil {
				return got
			}
			require.True(t, errors.Is(got.err, clusterqueue.ErrEmpty) || errors.Is(got.err, ErrUnavailable), "poll: %v", got.err)
			require.NoError(t, ctx.Err())
		}
	}
	first := pollSame(request)
	require.Equal(t, []clusterqueue.AttemptID{1, 2, 3}, attemptsOf(first.items))

	request.After = first.through
	parked := startPoll(ctx, gateway, request)
	requirePollParked(t, parked)
	oldLeader := c.nodes[leader].group(1)
	require.NoError(t, oldLeader.TransferLeadership(ctx, target.cfg.Peer.ID))
	require.Eventually(t, func() bool {
		return target.group(1).Status().Leader == target.cfg.Peer.ID
	}, 20*time.Second, 20*time.Millisecond)

	// The parked poll ends without losing its cursor; whoever leads now holds
	// the replicated flights.
	var lost, later []clusterqueue.AttemptID
	select {
	case got := <-parked:
		if got.err == nil {
			lost = attemptsOf(got.items)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the poll parked at the old leader never ended")
	}
	session.publish(target, [][]byte{[]byte("m4"), []byte("m5")})
	got := pollSame(request)
	later = append(later, lost...)
	later = append(later, attemptsOf(got.items)...)
	require.Subset(t, []clusterqueue.AttemptID{4, 5}, later)
	// Re-polling from the original cursor yields every flight once, in order.
	request.After = 0
	var all []clusterqueue.AttemptID
	for len(all) < 5 {
		page := pollSame(request)
		all = append(all, attemptsOf(page.items)...)
		request.After = page.through
	}
	require.Equal(t, []clusterqueue.AttemptID{1, 2, 3, 4, 5}, all, "no flight is lost or repeated across the transfer")
}

func TestPollAssignmentPageNodeWaitCapReturnsBusy(t *testing.T) {
	c := pushCluster(t, 1)
	n := c.nodes[0]
	request, _ := openPushSession(t, n, "poll-cap", 4)
	n.waitCount.Add(maxNodeWaitRequests)
	defer n.waitCount.Add(-maxNodeWaitRequests)
	_, _, _, err := n.PollAssignmentPage(t.Context(), request)
	require.ErrorIs(t, err, clusterraft.ErrBusy)
}

func TestPollAssignmentPageRefusesAnInvalidRequest(t *testing.T) {
	c := pushCluster(t, 1)
	_, after, _, err := c.nodes[0].PollAssignmentPage(t.Context(), clusterqueue.AssignmentRequest{After: 7})
	require.ErrorIs(t, err, clusterqueue.ErrInvalidCommand)
	require.EqualValues(t, 7, after)
}

func TestPollRequestOnTheWaitPathValidatesShardAndPacket(t *testing.T) {
	c := pushCluster(t, 1)
	n := c.nodes[0]
	request, _ := openPushSession(t, n, "poll-bound", 4)
	packet, err := clusterqueue.EncodeAssignmentRequest(request)
	require.NoError(t, err)
	data := append(make([]byte, 8), assignmentPollTag)
	data = append(data, packet...)
	wrong := append([]byte{0, 0, 0, 0, 0, 0, 0, 0xee}, data...)
	_, err = n.WaitCommand(t.Context(), wrong)
	require.Error(t, err, "an unknown shard is refused")
	valid := append([]byte{0, 0, 0, 0, 0, 0, 0, 1}, data...)
	response, err := n.WaitCommand(t.Context(), valid)
	require.NoError(t, err)
	require.Len(t, response, 9, "an idle poll answers with the idle code and no body")
	require.Equal(t, waitIdle, response[0])
	// A request that does not decode is refused.
	garbage := append([]byte{0, 0, 0, 0, 0, 0, 0, 1}, append(make([]byte, 8), assignmentPollTag, 0xa7, 1, 2)...)
	response, err = n.WaitCommand(t.Context(), garbage)
	require.NoError(t, err)
	require.Equal(t, invalidRead, response[0])
}

func TestPeerProtocolFencesAClientWithoutThePushAssignmentsOffset(t *testing.T) {
	c := pushCluster(t, 1)
	cfg := c.cfgs[0]
	v5 := deadLetterPeerProtocolOffset + indexedStatePeerProtocolOffset + refMovePeerProtocolOffset + crossShardLendPeerProtocolOffset +
		publishDedupPeerProtocolOffset + pipelinesPeerProtocolOffset + orderedSubmitPeerProtocolOffset
	for _, tc := range []struct {
		name    string
		version int
		ok      bool
	}{
		{"V5 sum", v5, false},
		{"V6 sum", v5 + pushAssignmentsPeerProtocolOffset, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer, err := clusterwire.NewClient(clusterwire.Config{
				Listen: cfg.Listen, ClusterID: cfg.ClusterID, Token: cfg.Token, AllowInsecure: true,
				ProtocolVersion: uint8(tc.version),
			})
			require.NoError(t, err)
			t.Cleanup(peer.Close)
			_, err = peer.Membership(t.Context(), cfg.Listen, nil)
			if tc.ok {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "HTTP status 401")
			}
		})
	}
}

// A lone process node answers its own poll in process: the page moves through
// localAssignmentResult with borrowed bodies and never takes a wire encoding.
func TestPollAssignmentPageOnALocalProcessNodeDeliversTheBorrowedPage(t *testing.T) {
	cfg := localTestConfig(t)
	cfg.ProcessDurability = true
	upgrade, err := clusterqueue.EncodeUpgradeMachine(clusterqueue.MachineVersionPushAssignments)
	require.NoError(t, err)
	cfg.UpgradeCommand = upgrade
	cache := clusterqueue.NewShardedHotPayloadCache()
	cfg.NewMachine = func(shard uint64) clusterraft.Machine {
		m := clusterqueue.NewHotPayloadMachine(cache.ForShard(shard))
		return queueMachine{&m}
	}
	n, err := OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.Eventually(t, func() bool { g := n.group(1); return g != nil && g.Leader() == n.cfg.Peer.ID }, 5*time.Second, 10*time.Millisecond)
	require.True(t, n.SupportsOwnedPublishes())
	require.Eventually(t, func() bool { return n.assignmentFramesAllowed(1) }, 10*time.Second, 20*time.Millisecond)

	request, session := openPushSession(t, n, "poll-local", 3)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := startPoll(ctx, n, request)
	requirePollParked(t, done)
	session.publish(n, [][]byte{[]byte("x"), []byte("y")})
	got := awaitPoll(t, done, 5*time.Second)
	require.NoError(t, got.err)
	require.Len(t, got.items, 2)
	require.Equal(t, []byte("x"), got.items[0].Body)
	require.Equal(t, []byte("y"), got.items[1].Body)
	require.Zero(t, got.depth.Ready)
	clusterqueue.ReleaseDeliveryBodies(got.items)

	idle := request
	idle.After = got.through
	got = awaitPoll(t, startPoll(ctx, n, idle), 5*time.Second)
	require.ErrorIs(t, got.err, clusterqueue.ErrEmpty)

	foreign := request
	foreign.Owner = "someone-else"
	got = awaitPoll(t, startPoll(ctx, n, foreign), 5*time.Second)
	require.ErrorIs(t, got.err, clusterqueue.ErrSessionOwner)
}

func TestAssignmentFramesAreAllowedByMode(t *testing.T) {
	require.True(t, (&Node{cfg: Config{ExperimentalAssignments: true}}).assignmentFramesAllowed(1))
	require.False(t, (&Node{groups: map[uint64]*clusterraft.Group{}}).assignmentFramesAllowed(1), "a shard this node does not host is refused")
}

// The group's waiter cap answers busy over the wire, and the gateway sees an
// error it can back off on rather than a silent unavailable.
func TestPollAssignmentPageGroupWaiterCapReachesTheGatewayAsBusy(t *testing.T) {
	c := pushCluster(t, 3)
	leader := c.leader()
	gateway := c.nodes[(leader+1)%3]
	request, _ := openPushSession(t, c.nodes[leader], "poll-busy", 4)
	group := c.nodes[leader].group(1)
	ctx, cancel := context.WithCancel(t.Context())
	parked := make(chan error, 256)
	for range 256 {
		go func() {
			parked <- group.WaitApplied(ctx, func(clusterraft.Machine) (bool, error) { return false, nil })
		}()
	}
	t.Cleanup(func() {
		cancel()
		for range 256 {
			<-parked
		}
	})
	require.Eventually(t, func() bool {
		_, _, _, err := gateway.PollAssignmentPage(t.Context(), request)
		return errors.Is(err, clusterraft.ErrBusy)
	}, 10*time.Second, 50*time.Millisecond)
	_, _, _, err := c.nodes[leader].PollAssignmentPage(t.Context(), request)
	require.ErrorIs(t, err, clusterraft.ErrBusy, "the leader's own gateway sees the same refusal")
}

func TestPollAssignmentPageCanceledPollReturnsTheContextError(t *testing.T) {
	c := pushCluster(t, 3)
	leader := c.leader()
	request, _ := openPushSession(t, c.nodes[leader], "poll-cancel", 4)
	for name, n := range map[string]*Node{"leader": c.nodes[leader], "follower": c.nodes[(leader+1)%3]} {
		ctx, cancel := context.WithCancel(t.Context())
		done := startPoll(ctx, n, request)
		requirePollParked(t, done)
		cancel()
		got := awaitPoll(t, done, 500*time.Millisecond)
		require.ErrorIs(t, got.err, context.Canceled, name)
		require.Empty(t, got.items, name)
	}
}

// A watermark ahead of the cursor with every flight past it settled is not
// work: the poll skips the settled range and parks for the next assignment.
func TestPollAssignmentPageSkipsASettledRangeInsteadOfReturningAnEmptyPage(t *testing.T) {
	c := pushCluster(t, 1)
	n := c.nodes[0]
	request, session := openPushSession(t, n, "poll-settled", 2)
	session.publish(n, [][]byte{[]byte("a"), []byte("b")})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	first := awaitPoll(t, startPoll(ctx, n, request), 5*time.Second)
	require.NoError(t, first.err)
	require.Len(t, first.items, 2)
	for _, item := range first.items {
		ack := session.command(clusterqueue.AckMessage)
		ack.Attempt, ack.Session, ack.Owner = item.Attempt, request.Session, request.Owner
		submitCommand(t, n, ack)
	}

	done := startPoll(ctx, n, request)
	requirePollParked(t, done)
	session.publishOne(n, []byte("c"))
	got := awaitPoll(t, done, 5*time.Second)
	require.NoError(t, got.err)
	require.Len(t, got.items, 1)
	require.Equal(t, []byte("c"), got.items[0].Body)
	require.Equal(t, got.items[0].Attempt, got.through)
}

// A new leader serves the cursor the old one handed out. Until it applies an
// entry of its own term it can lack the session or the flights, and answering
// from that state would fail the consumer with ErrUnknownSession or
// ErrUnknownAttempt.
func TestPollAssignmentPageNewLeaderServesTheOldCursor(t *testing.T) {
	c := pushCluster(t, 3)
	request, session := openPushSession(t, c.nodes[c.leader()], "poll-old-cursor", 64)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	next := byte('a')
	publish := func() {
		leader := c.nodes[c.leader()]
		session.publishOne(leader, []byte{next})
		next++
	}
	publish()
	first := awaitPoll(t, startPoll(ctx, c.nodes[0], request), 10*time.Second)
	require.NoError(t, first.err)
	request.After = first.through

	for round := range 3 {
		old := c.leader()
		target := c.nodes[(old+1+round%2)%3]
		require.NoError(t, c.nodes[old].group(1).TransferLeadership(ctx, target.cfg.Peer.ID))
		require.Eventually(t, func() bool { return target.group(1).Status().Leader == target.cfg.Peer.ID }, 20*time.Second, 5*time.Millisecond)
		// Poll the old cursor from every node at once, as gateways would.
		results := make([]<-chan pollResult, len(c.nodes))
		for i, n := range c.nodes {
			pollCtx, stop := context.WithTimeout(ctx, 700*time.Millisecond)
			defer stop()
			results[i] = startPoll(pollCtx, n, request)
		}
		publish()
		for i, done := range results {
			got := awaitPoll(t, done, 10*time.Second)
			require.NotErrorIs(t, got.err, clusterqueue.ErrUnknownAttempt, "node %d round %d", i+1, round)
			require.NotErrorIs(t, got.err, clusterqueue.ErrUnknownSession, "node %d round %d", i+1, round)
			require.NotErrorIs(t, got.err, clusterqueue.ErrQueueNotFound, "node %d round %d", i+1, round)
			if got.err == nil {
				require.Equal(t, request.After+1, got.items[0].Attempt, "node %d round %d", i+1, round)
			}
		}
		page := awaitPoll(t, startPoll(ctx, c.nodes[(old+2)%3], request), 10*time.Second)
		require.NoError(t, page.err)
		require.Len(t, page.items, 1)
		require.Equal(t, request.After+1, page.items[0].Attempt)
		request.After = page.through
	}
}

func TestSupportsPushAssignmentsNeedsPeers(t *testing.T) {
	c := pushCluster(t, 3)
	for _, n := range c.nodes {
		require.True(t, n.SupportsPushAssignments())
	}
}

// The assignment gate answers from the shard's leader. A node that does not lead
// redirects, whatever version it has applied, and a leader that has not applied
// an entry of its own term can't tell a shard that never upgraded from one whose
// upgrade it has not applied yet, so it answers unavailable and the caller
// retries. Only a caught-up leader's refusal is certain.
func TestAssignmentGateAnswersFromTheLeaderOnly(t *testing.T) {
	c := newQueueClusterAt(t, 3, 3, 0, 1, clusterqueue.MachineVersionPipelines)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader, follower := c.nodes[leaderIndex], c.nodes[(leaderIndex+1)%3]
	require.Eventually(t, func() bool {
		return follower.group(1) != nil && follower.group(1).Status().Leader == leader.cfg.Peer.ID
	}, 10*time.Second, 10*time.Millisecond)
	command := []byte{2, 0, 0}
	assert := func(t *testing.T, n *Node, id uint64, want int) {
		t.Helper()
		_, early := n.proposalTarget(id, command)
		require.Equal(t, want, int(early.code), "proposalTarget")
		started, err := n.startAsync(context.Background(), id, command)
		require.NoError(t, err)
		require.Nil(t, started.accepted)
		require.Equal(t, want, int(started.refusal.code), "startAsync")
		if want == int(committed) {
			require.Equal(t, clusterqueue.InvalidCommandReply(), started.refusal.body)
		}
	}

	t.Run("follower redirects", func(t *testing.T) {
		assert(t, follower, 1, int(redirect))
	})
	t.Run("fresh leader is unavailable", func(t *testing.T) {
		leader.leaderCaughtUp = func(*clusterraft.Group) bool { return false }
		t.Cleanup(func() { leader.leaderCaughtUp = nil })
		assert(t, leader, 1, int(unavailable))
	})
	t.Run("caught-up leader refuses for certain", func(t *testing.T) {
		require.Eventually(t, func() bool {
			_, early := leader.proposalTarget(1, command)
			return early.code == committed
		}, 10*time.Second, 10*time.Millisecond)
		assert(t, leader, 1, int(committed))
	})
}

// A cursor past the session's watermark means the leader trails the state the
// cursor came from. The leader sends the poll on (unavailable) instead of
// answering ErrUnknownAttempt, which would end a healthy consumer.
func TestPollAssignmentPageCursorPastTheWatermarkIsNotAnAnswer(t *testing.T) {
	c := pushCluster(t, 3)
	request, session := openPushSession(t, c.nodes[c.leader()], "poll-stale", 4)
	session.publishOne(c.nodes[c.leader()], []byte("a"))
	request.After = 50
	for _, n := range c.nodes {
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		_, _, _, err := n.PollAssignmentPage(ctx, request)
		cancel()
		require.Error(t, err)
		require.NotErrorIs(t, err, clusterqueue.ErrUnknownAttempt)
	}
}

// A session this leader never issued came from committed state it has not
// applied, so the leader is deposed or lagging. It sends the poll on
// (unavailable) instead of answering ErrUnknownSession, which would end a
// healthy consumer. The session it does hold keeps working.
func TestPollAssignmentPageUnissuedSessionIsNotAnAnswer(t *testing.T) {
	c := pushCluster(t, 3)
	request, session := openPushSession(t, c.nodes[c.leader()], "poll-stale-session", 4)
	session.publishOne(c.nodes[c.leader()], []byte("a"))

	unissued := request
	unissued.Session += 3
	for _, n := range c.nodes {
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		_, _, _, err := n.PollAssignmentPage(ctx, unissued)
		cancel()
		require.Error(t, err)
		require.NotErrorIs(t, err, clusterqueue.ErrUnknownSession)
	}

	var stale uint64
	for _, n := range c.nodes {
		stale += n.StaleAssignmentPolls()
	}
	require.Positive(t, stale, "a poll sent on as stale must be counted")

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	items, _, _, err := c.nodes[c.leader()].PollAssignmentPage(ctx, request)
	require.NoError(t, err)
	require.Len(t, items, 1)
}
