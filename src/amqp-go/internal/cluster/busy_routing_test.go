package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// fillToPressure publishes 512 KiB bodies through n until the journal quota
// refuses one. Other busy refusals (a stalled writer, queue depth) end
// nothing: they are transient, and the caller needs the quota's pressure.
func fillToPressure(t *testing.T, n *Node, queue string) {
	t.Helper()
	command, err := clusterqueue.EncodePublishCommand(queue, 0, clusterqueue.PublishRecord{Body: bytes.Repeat([]byte{0xAB}, 512<<10)})
	require.NoError(t, err)
	for published, busy := 0, 0; ; {
		require.Less(t, published, 400, "the quota never reached pressure")
		require.Less(t, busy, 1000, "publishes stayed busy without quota pressure")
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		_, err := n.Submit(ctx, queue, command)
		cancel()
		switch {
		case errors.Is(err, clusterraft.ErrQuotaPressure):
			return
		case errors.Is(err, clusterraft.ErrBusy):
			busy++
			time.Sleep(10 * time.Millisecond)
		default:
			require.NoError(t, err)
			published++
		}
	}
}

// A refused publish must reach the caller as clusterraft.ErrBusy, wrapped in
// ErrUnavailable so retryRoute keeps probing, because the server parks a busy
// publish and nacks an unavailable one.
func TestQuotaPressureParksPublishesAndStillCommitsAcks(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 256<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader, remote := c.nodes[leaderIndex], c.nodes[1-leaderIndex]
	s := openQueueSession(t, leader, "stuck")
	s.publishOne(leader, []byte("stuck"))
	claim := s.command(clusterqueue.ClaimMessage)
	claimed := submitCommand(t, leader, claim)
	require.Equal(t, []byte("stuck"), claimed.Result.Delivery.Body)

	fillToPressure(t, leader, s.queue)

	publish, err := clusterqueue.EncodePublishCommand(s.queue, 0, clusterqueue.PublishRecord{Body: []byte("blocked")})
	require.NoError(t, err)
	for name, via := range map[string]*Node{"local leader": leader, "remote leader": remote} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			defer cancel()
			_, err := via.Submit(ctx, s.queue, publish)
			require.ErrorIs(t, err, clusterraft.ErrBusy, "the server must see busy and park, not nack")
			require.ErrorIs(t, err, ErrUnavailable, "retryRoute keeps probing while busy")
		})
	}

	// The ack that frees the stuck message still commits, locally and through
	// the follower.
	ack := s.command(clusterqueue.AckMessage)
	ack.Attempt = claimed.Result.Delivery.Attempt
	submitCommand(t, remote, ack)
}

// routeWithoutRetryWait runs route, which routes through n, and returns its
// error. A route that pauses to probe again instead of returning fails the
// test: the pause blocks until the test ends, so such a route never returns.
func routeWithoutRetryWait(t *testing.T, n *Node, route func() error) error {
	t.Helper()
	waited := make(chan struct{}, 1)
	n.routeRetryWait = func(context.Context) bool {
		waited <- struct{}{}
		<-t.Context().Done()
		return false
	}
	done := make(chan error, 1)
	go func() { done <- route() }()
	select {
	case err := <-done:
		return err
	case <-waited:
		t.Fatal("the route paused to probe again instead of returning the refusal")
	case <-time.After(10 * time.Second):
		t.Fatal("the route never returned")
	}
	return nil
}

// A busy refusal proposed nothing and the server paces the retry, so
// retryRoute must not keep probing the leader with the full payload.
func TestRetryRouteReturnsBusyAfterOneAttempt(t *testing.T) {
	node := &Node{}
	calls := 0
	try := func(context.Context, uint64, []byte) ([]byte, error) {
		calls++
		return nil, errRefusedBusy
	}
	err := routeWithoutRetryWait(t, node, func() error {
		_, err := node.retryRoute(context.Background(), 1, nil, try)
		return err
	})
	require.ErrorIs(t, err, clusterraft.ErrBusy)
	require.ErrorIs(t, err, ErrUnavailable)
	require.Equal(t, 1, calls)
}

func TestRetryRouteBusyAfterLeaderChangeStillReturnsAtOnce(t *testing.T) {
	node := &Node{}
	pauses := 0
	node.routeRetryWait = func(context.Context) bool {
		pauses++
		return pauses < 3
	}
	calls := 0
	try := func(context.Context, uint64, []byte) ([]byte, error) {
		calls++
		if calls < 3 {
			return nil, ErrUnavailable
		}
		return nil, errRefusedBusy
	}
	_, err := node.retryRoute(context.Background(), 1, nil, try)
	require.ErrorIs(t, err, clusterraft.ErrBusy)
	require.Equal(t, 3, calls, "plain unavailable keeps retrying until a busy refusal")
	require.Equal(t, 2, pauses, "each retry follows one pause")

	// The third pause reports the context ended: unavailable to the end.
	calls = -100
	_, err = node.retryRoute(context.Background(), 1, nil, try)
	require.ErrorIs(t, err, ErrUnavailable)
	require.NotErrorIs(t, err, clusterraft.ErrBusy, "plain unavailable stays unavailable")
	require.Equal(t, -99, calls)
}

func TestSnapshotChunkRejectsUnknownGroupAndSender(t *testing.T) {
	node := &Node{groups: map[uint64]*clusterraft.Group{}}
	_, err := node.SnapshotChunk(context.Background(), clusterwire.SnapshotChunk{Group: 9, From: 2, Index: 1, Term: 1, Total: 1})
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestPrepareSnapshotTokensLeavesOtherMessagesAlone(t *testing.T) {
	plain := raftSendTestSnapshot(5)
	app := raftSendTestAppend(1)
	messages := []*pb.Message{plain, app}
	require.NoError(t, prepareSnapshotTokens(nil, messages))
	require.Same(t, plain, messages[0])
	require.Same(t, app, messages[1])
}

func TestExecuteProposalClassifiesRefusalsBeforeTheLog(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 256<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader := c.nodes[leaderIndex]
	publish, err := clusterqueue.EncodePublishCommand("q", 0, clusterqueue.PublishRecord{Body: []byte("x")})
	require.NoError(t, err)

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	require.Equal(t, unavailable, leader.executeProposal(expired, 1, publish, nil).code,
		"nothing was proposed, so the publish is safe to retry")

	// With the follower gone the entry reaches the log but cannot commit.
	c.stop(1 - leaderIndex)
	ctx, cancelTimeout := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancelTimeout()
	require.Equal(t, uncertain, leader.executeProposal(ctx, 1, publish, nil).code,
		"a proposal in the log may still commit")
}

func TestProposalErrorReplyChecksPostProposeSentinelsFirst(t *testing.T) {
	status := func() clusterraft.Status { return clusterraft.Status{Leader: 7} }
	cases := []struct {
		name string
		err  error
		want reply
	}{
		{"leadership lost wrapping busy", errors.Join(clusterraft.ErrLeadershipLost, clusterraft.ErrBusy), reply{code: uncertain}},
		{"leadership lost wrapping not proposed", errors.Join(clusterraft.ErrLeadershipLost, clusterraft.ErrNotProposed), reply{code: uncertain}},
		{"leadership lost wrapping not leader", errors.Join(clusterraft.ErrLeadershipLost, clusterraft.ErrNotLeader), reply{code: uncertain}},
		{"busy", clusterraft.ErrBusy, reply{code: busy}},
		{"quota pressure", clusterraft.ErrQuotaPressure, reply{code: quotaPressure}},
		{"quota pressure wrapped", fmt.Errorf("x: %w", clusterraft.ErrQuotaPressure), reply{code: quotaPressure}},
		{"leadership lost wrapping quota pressure", errors.Join(clusterraft.ErrLeadershipLost, clusterraft.ErrQuotaPressure), reply{code: uncertain}},
		{"not leader", clusterraft.ErrNotLeader, reply{code: redirect, leader: 7}},
		{"not proposed", clusterraft.ErrNotProposed, reply{code: unavailable}},
		{"too large", clusterraft.ErrTooLarge, reply{code: oversize}},
		{"other", errors.New("x"), reply{code: uncertain}},
	}
	for _, c := range cases {
		require.Equal(t, c.want, proposalErrorReply(c.err, status), c.name)
	}
}

// A remote leader's quota refusal travels as its own wire code and comes back
// as ErrQuotaPressure, so the dead-letter worker still backs off cross-shard.
func TestRoutedRefusalKeepsQuotaPressure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		code     byte
		pressure bool
	}{
		{"quota pressure", quotaPressure, true},
		{"plain busy", busy, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clusterwire.Config{
				ClusterID: "routing-pressure", Listen: "127.0.0.1:0", Timeout: time.Second,
				Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)), AllowInsecure: true,
			}
			addr := startRoutingPeer(t, cfg, func() ([]byte, error) {
				return encodeReply(reply{code: tc.code}), nil
			})
			client, err := clusterwire.NewClient(cfg)
			require.NoError(t, err)
			t.Cleanup(client.Close)
			node := &Node{client: client, routes: make(map[uint64]uint64)}
			node.current.Store(&view{
				Nodes:      []Peer{{ID: 1, Address: addr}},
				Placements: []placement{{Group: 1, Voters: []uint64{1}}},
			})
			err = routeWithoutRetryWait(t, node, func() error {
				_, err := node.retryRoute(context.Background(), 1, []byte("command"), node.trySubmit)
				return err
			})
			require.ErrorIs(t, err, ErrUnavailable)
			require.ErrorIs(t, err, clusterraft.ErrBusy)
			require.Equal(t, tc.pressure, errors.Is(err, clusterraft.ErrQuotaPressure))
		})
	}
}

// A leader that refuses a command for backpressure was reached: the error
// must say what it refused for, still be retried as ErrUnavailable, and not
// claim that the shard has no leader.
func TestARefusalIsNotReportedAsAMissingLeader(t *testing.T) {
	for _, tc := range []struct{ err, cause error }{
		{errRefusedBusy, clusterraft.ErrBusy}, {errRefusedPressure, clusterraft.ErrQuotaPressure},
	} {
		require.ErrorIs(t, tc.err, ErrUnavailable)
		require.ErrorIs(t, tc.err, tc.cause)
		require.ErrorIs(t, tc.err, clusterraft.ErrBusy)
		require.NotContains(t, tc.err.Error(), ErrUnavailable.Error())
		require.Contains(t, tc.err.Error(), tc.cause.Error())
	}
	require.NotErrorIs(t, errRefusedBusy, clusterraft.ErrQuotaPressure)
	require.NotErrorIs(t, ErrUnavailable, clusterraft.ErrBusy)
}
