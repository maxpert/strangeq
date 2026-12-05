package cluster

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
)

// orderedPeer is a peer that serves the streamed command path.
type orderedPeer struct {
	routingPeer
	start func(context.Context, []byte) (clusterwire.AsyncCommand, error)
}

func (p orderedPeer) CommandAsync(ctx context.Context, body []byte) (clusterwire.AsyncCommand, error) {
	return p.start(ctx, body)
}

func orderedWireConfig() clusterwire.Config {
	return clusterwire.Config{
		ClusterID: "ordered-routing", Listen: "127.0.0.1:0", Timeout: 2 * time.Second,
		Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)), AllowInsecure: true,
	}
}

func refusalCommand(r reply) func(context.Context, []byte) (clusterwire.AsyncCommand, error) {
	return func(context.Context, []byte) (clusterwire.AsyncCommand, error) {
		return clusterwire.AsyncCommand{Prefix: appendReplyPrefix(nil, r), Output: r.body}, nil
	}
}

func acceptedCommand(proposed *atomic.Int32, commit func(context.Context) reply) func(context.Context, []byte) (clusterwire.AsyncCommand, error) {
	return func(context.Context, []byte) (clusterwire.AsyncCommand, error) {
		proposed.Add(1)
		return clusterwire.AsyncCommand{Wait: func(ctx context.Context) ([]byte, []byte, error) {
			r := commit(ctx)
			return appendReplyPrefix(nil, r), r.body, nil
		}}, nil
	}
}

// orderedNode routes group 1 over the given peer addresses, in ID order.
func orderedNode(t *testing.T, addrs ...string) *Node {
	t.Helper()
	client, err := clusterwire.NewClient(orderedWireConfig())
	require.NoError(t, err)
	t.Cleanup(client.Close)
	node := &Node{client: client, routes: make(map[uint64]uint64)}
	v := &view{Placements: []placement{{Group: 1}}}
	for i, addr := range addrs {
		id := uint64(i + 1)
		v.Nodes = append(v.Nodes, Peer{ID: id, Address: addr})
		v.Placements[0].Voters = append(v.Placements[0].Voters, id)
	}
	node.current.Store(v)
	return node
}

// waitResult is what an ordered wait returned.
type waitResult struct {
	body []byte
	err  error
}

// awaitClosed waits for ch to close, as a hang guard.
func awaitClosed(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatal(msg)
	}
}

func noLocal(t *testing.T) orderedLocal {
	return func(context.Context, uint64, []byte) (asyncStart, error) {
		t.Error("the local node is not a target here")
		return asyncStart{}, nil
	}
}

func TestOrderedRemoteReturnsAtAcceptBeforeCommit(t *testing.T) {
	var proposed atomic.Int32
	release, holding := make(chan struct{}), make(chan struct{})
	leader := startOrderedPeer(t, orderedPeer{start: acceptedCommand(&proposed, func(ctx context.Context) reply {
		close(holding)
		select {
		case <-release:
			return reply{body: []byte("committed")}
		case <-ctx.Done():
			return reply{code: uncertain}
		}
	})})
	node := orderedNode(t, leader)
	wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
	require.NoError(t, err, "accepted must arrive while the commit is held")
	require.EqualValues(t, 1, proposed.Load())

	got := make(chan waitResult, 1)
	go func() {
		body, err := wait(context.Background())
		got <- waitResult{body, err}
	}()
	// The leader holds the commit with the wait outstanding. Only the release
	// lets it reply, and only that reply carries "committed".
	awaitClosed(t, holding, "the leader never held the commit")
	close(release)
	result := <-got
	require.NoError(t, result.err)
	require.Equal(t, []byte("committed"), result.body, "wait returned before the commit")
	require.Equal(t, uint64(1), node.routes[1], "an accepting leader becomes the route")
}

func TestOrderedRemoteWindowKeepsCallOrder(t *testing.T) {
	var order atomic.Int32
	seen := make(chan int32, 8)
	release := make(chan struct{})
	leader := startOrderedPeer(t, orderedPeer{start: func(_ context.Context, body []byte) (clusterwire.AsyncCommand, error) {
		seen <- int32(body[8])
		order.Add(1)
		return clusterwire.AsyncCommand{Wait: func(context.Context) ([]byte, []byte, error) {
			<-release
			return appendReplyPrefix(nil, reply{}), body[8:], nil
		}}, nil
	}})
	node := orderedNode(t, leader)
	var waits []func(context.Context) ([]byte, error)
	for i := range 4 {
		wait, err := node.submitOrderedRoute(context.Background(), 1, []byte{byte(i)}, noLocal(t))
		require.NoError(t, err)
		waits = append(waits, wait)
	}
	for i := range 4 {
		require.Equal(t, int32(i), <-seen, "the leader must see the entries in call order")
	}
	close(release)
	for i, wait := range waits {
		body, err := wait(context.Background())
		require.NoError(t, err)
		require.Equal(t, []byte{byte(i)}, body)
	}
}

func TestOrderedRemoteDropAfterAcceptIsUncertain(t *testing.T) {
	for name, commit := range map[string]func(ctx context.Context) ([]byte, []byte, error){
		"leader aborts the stream": func(context.Context) ([]byte, []byte, error) { return nil, nil, errors.New("apply failed") },
		"leader reports uncertain": func(context.Context) ([]byte, []byte, error) {
			return appendReplyPrefix(nil, reply{code: uncertain}), nil, nil
		},
		"leader sends a bad frame": func(context.Context) ([]byte, []byte, error) { return []byte{200, 1}, nil, nil },
	} {
		t.Run(name, func(t *testing.T) {
			var proposed atomic.Int32
			leader := startOrderedPeer(t, orderedPeer{start: func(context.Context, []byte) (clusterwire.AsyncCommand, error) {
				proposed.Add(1)
				return clusterwire.AsyncCommand{Wait: commit}, nil
			}})
			node := orderedNode(t, leader)
			wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
			require.NoError(t, err, "the entry was accepted, so the call itself succeeded")
			_, err = wait(context.Background())
			require.ErrorIs(t, err, ErrUncertain)
			require.EqualValues(t, 1, proposed.Load(), "an uncertain entry must not be proposed again")
		})
	}
}

func TestOrderedRemoteConnectionLossBeforeAcceptIsUncertainNotRetried(t *testing.T) {
	var requests atomic.Int32
	dropper := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		requests.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		require.NoError(t, err)
		_ = conn.Close()
	}))
	defer dropper.Close()
	var proposed atomic.Int32
	next := startOrderedPeer(t, orderedPeer{start: acceptedCommand(&proposed, func(context.Context) reply { return reply{} })})
	node := orderedNode(t, dropper.Listener.Addr().String(), next)
	wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
	require.NoError(t, err, "the entry may be in the leader's log, so this is not a retryable error")
	_, err = wait(context.Background())
	require.ErrorIs(t, err, ErrUncertain)
	require.EqualValues(t, 1, requests.Load())
	require.Zero(t, proposed.Load(), "an uncertain entry must not go to the next peer")
}

func TestOrderedRemoteRefusalBeforeAcceptIsRetryableWithNothingProposed(t *testing.T) {
	t.Run("redirect to the leader", func(t *testing.T) {
		var proposedByLeader atomic.Int32
		leader := startOrderedPeer(t, orderedPeer{start: acceptedCommand(&proposedByLeader, func(context.Context) reply {
			return reply{body: []byte("done")}
		})})
		follower := startOrderedPeer(t, orderedPeer{start: func(context.Context, []byte) (clusterwire.AsyncCommand, error) {
			r := reply{code: redirect, leader: 2}
			return clusterwire.AsyncCommand{Prefix: appendReplyPrefix(nil, r)}, nil
		}})
		node := orderedNode(t, follower, leader)
		wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
		require.NoError(t, err)
		body, err := wait(context.Background())
		require.NoError(t, err)
		require.Equal(t, []byte("done"), body)
		require.EqualValues(t, 1, proposedByLeader.Load())
		require.Equal(t, uint64(2), node.routes[1])
	})
	for name, tc := range map[string]struct {
		code   byte
		target error
		not    error
	}{
		"busy":           {busy, clusterraft.ErrBusy, clusterraft.ErrQuotaPressure},
		"quota pressure": {quotaPressure, clusterraft.ErrQuotaPressure, nil},
	} {
		t.Run(name, func(t *testing.T) {
			peer := startOrderedPeer(t, orderedPeer{start: refusalCommand(reply{code: tc.code})})
			node := orderedNode(t, peer)
			var wait func(context.Context) ([]byte, error)
			err := routeWithoutRetryWait(t, node, func() error {
				var err error
				wait, err = node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
				return err
			})
			require.Nil(t, wait, "a refusal before the log returns no wait")
			require.ErrorIs(t, err, ErrUnavailable)
			require.ErrorIs(t, err, clusterraft.ErrBusy)
			require.ErrorIs(t, err, tc.target)
			if tc.not != nil {
				require.NotErrorIs(t, err, tc.not)
			}
		})
	}
	t.Run("unavailable then accepted", func(t *testing.T) {
		var calls, proposed atomic.Int32
		peer := startOrderedPeer(t, orderedPeer{start: func(ctx context.Context, body []byte) (clusterwire.AsyncCommand, error) {
			if calls.Add(1) < 3 {
				return refusalCommand(reply{code: unavailable})(ctx, body)
			}
			return acceptedCommand(&proposed, func(context.Context) reply { return reply{body: []byte("ok")} })(ctx, body)
		}})
		node := orderedNode(t, peer)
		wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
		require.NoError(t, err)
		body, err := wait(context.Background())
		require.NoError(t, err)
		require.Equal(t, []byte("ok"), body)
		require.EqualValues(t, 1, proposed.Load(), "the refused attempts proposed nothing")
	})
	t.Run("no leader before the caller's context ends", func(t *testing.T) {
		var probes atomic.Int32
		refuse := refusalCommand(reply{code: unavailable})
		peer := startOrderedPeer(t, orderedPeer{start: func(ctx context.Context, body []byte) (clusterwire.AsyncCommand, error) {
			probes.Add(1)
			return refuse(ctx, body)
		}})
		node := orderedNode(t, peer)
		// The context ends in the pause before the third probe. A context that
		// ends while a probe is on the wire is a different case: the peer may
		// have proposed the entry, so the route answers with an uncertain wait.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pauses := 0
		node.routeRetryWait = func(ctx context.Context) bool {
			pauses++
			if pauses < 2 {
				return true
			}
			cancel()
			<-ctx.Done()
			return false
		}
		wait, err := node.submitOrderedRoute(ctx, 1, []byte("publish"), noLocal(t))
		require.Nil(t, wait)
		require.ErrorIs(t, err, ErrUnavailable)
		require.NotErrorIs(t, err, clusterraft.ErrBusy)
		require.EqualValues(t, 2, probes.Load(), "an unavailable leader is probed again until the context ends")
	})
	t.Run("oversize", func(t *testing.T) {
		peer := startOrderedPeer(t, orderedPeer{start: refusalCommand(reply{code: oversize})})
		node := orderedNode(t, peer)
		_, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
		require.ErrorIs(t, err, clusterraft.ErrTooLarge)
		_, err = node.submitOrderedRoute(context.Background(), 1, make([]byte, maxEntryBytes), noLocal(t))
		require.ErrorIs(t, err, clusterraft.ErrTooLarge)
	})
	t.Run("final answer without a proposal", func(t *testing.T) {
		peer := startOrderedPeer(t, orderedPeer{start: refusalCommand(reply{body: clusterqueue.InvalidCommandReply()})})
		node := orderedNode(t, peer)
		wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
		require.NoError(t, err)
		body, err := wait(context.Background())
		require.NoError(t, err)
		require.Equal(t, clusterqueue.InvalidCommandReply(), body)
	})
	t.Run("refusal the leader cannot classify", func(t *testing.T) {
		peer := startOrderedPeer(t, orderedPeer{start: refusalCommand(reply{code: uncertain})})
		node := orderedNode(t, peer)
		wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
		require.NoError(t, err)
		_, err = wait(context.Background())
		require.ErrorIs(t, err, ErrUncertain)
	})
}

func TestOrderedRemoteSkipsPeersThatWereNeverReached(t *testing.T) {
	var proposed atomic.Int32
	live := startOrderedPeer(t, orderedPeer{start: acceptedCommand(&proposed, func(context.Context) reply { return reply{body: []byte("ok")} })})
	// Port zero is rejected before any connection, so nothing could be sent.
	node := orderedNode(t, "127.0.0.1:0", live)
	wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
	require.NoError(t, err)
	body, err := wait(context.Background())
	require.NoError(t, err)
	require.Equal(t, []byte("ok"), body)
	require.EqualValues(t, 1, proposed.Load())
}

func TestOrderedRemoteMixedVersionPeerFallsBackToSynchronousSubmit(t *testing.T) {
	var sync atomic.Int32
	// This peer authenticates but has no streamed path, as a binary from before it.
	legacy := startRoutingPeer(t, orderedWireConfig(), func() ([]byte, error) {
		sync.Add(1)
		return append(make([]byte, 9), "committed"...), nil
	})
	node := orderedNode(t, legacy)
	wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
	require.NoError(t, err)
	// The fallback returns after the commit, so its wait is already done: it
	// answers even a context canceled before the call.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	body, err := wait(canceled)
	require.NoError(t, err, "the fallback returns after the commit, so its wait is already done")
	require.Equal(t, []byte("committed"), body)
	require.EqualValues(t, 1, sync.Load(), "one synchronous Submit, a window of one")

	t.Run("an uncertain synchronous result stays uncertain", func(t *testing.T) {
		legacy := startRoutingPeer(t, orderedWireConfig(), func() ([]byte, error) {
			return nil, errors.New("outcome lost")
		})
		node := orderedNode(t, legacy)
		wait, err := node.submitOrderedRoute(context.Background(), 1, []byte("publish"), noLocal(t))
		require.NoError(t, err)
		_, err = wait(context.Background())
		require.ErrorIs(t, err, ErrUncertain)
	})
	t.Run("an unavailable synchronous result is an error with nothing proposed", func(t *testing.T) {
		node := orderedNode(t, "127.0.0.1:0")
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		wait, err := node.submitOrderedRoute(ctx, 1, []byte("publish"), noLocal(t))
		require.Nil(t, wait)
		require.ErrorIs(t, err, ErrUnavailable)
	})
}

func startOrderedPeer(t *testing.T, handler orderedPeer) string {
	t.Helper()
	if handler.routingPeer == nil {
		handler.routingPeer = func() ([]byte, error) { return nil, errors.New("synchronous path unused") }
	}
	server, err := clusterwire.NewServer(orderedWireConfig(), handler)
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Close(ctx)
	})
	return server.Addr().String()
}

// A two-node cluster with a fake asynchronous propose on the leader exercises the
// real routing, the real peer handler and the authenticated wire.
func TestOrderedSubmitThroughRealClusterNodes(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 256<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader, follower := c.nodes[leaderIndex], c.nodes[1-leaderIndex]
	local := func(n *Node) orderedLocal {
		return func(ctx context.Context, id uint64, data []byte) (asyncStart, error) {
			return n.startAsync(ctx, id, data)
		}
	}
	gate, holding := make(chan struct{}), make(chan struct{})
	var holds atomic.Int32
	var proposed atomic.Int32
	leader.asyncPropose = func(_ context.Context, _ *clusterraft.Group, data []byte) (func(context.Context) ([]byte, error), error) {
		proposed.Add(1)
		return func(ctx context.Context) ([]byte, error) {
			if holds.Add(1) == 1 {
				close(holding)
			}
			select {
			case <-gate:
				return append([]byte("applied:"), data...), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}, nil
	}

	t.Run("accepted before commit, from the follower", func(t *testing.T) {
		wait, err := follower.submitOrderedRoute(context.Background(), 1, []byte("cmd"), local(follower))
		require.NoError(t, err)
		require.EqualValues(t, 1, proposed.Load())
		finished := make(chan waitResult, 1)
		go func() {
			body, err := wait(context.Background())
			finished <- waitResult{body, err}
		}()
		// The leader holds the commit with the wait outstanding. Only the gate
		// lets it apply, and only then does the reply carry "applied:".
		awaitClosed(t, holding, "the leader never held the commit")
		close(gate)
		result := <-finished
		require.NoError(t, result.err)
		require.Equal(t, []byte("applied:cmd"), result.body, "wait returned before the commit")
	})
	t.Run("local leader takes the local start", func(t *testing.T) {
		wait, err := leader.submitOrderedRoute(context.Background(), 1, []byte("cmd2"), local(leader))
		require.NoError(t, err)
		body, err := wait(context.Background())
		require.NoError(t, err)
		require.Equal(t, []byte("applied:cmd2"), body)
	})
	t.Run("busy before the log", func(t *testing.T) {
		before := proposed.Load()
		leader.asyncPropose = func(context.Context, *clusterraft.Group, []byte) (func(context.Context) ([]byte, error), error) {
			return nil, clusterraft.ErrBusy
		}
		wait, err := follower.submitOrderedRoute(context.Background(), 1, []byte("cmd"), local(follower))
		require.Nil(t, wait)
		require.ErrorIs(t, err, clusterraft.ErrBusy)
		require.Equal(t, before, proposed.Load())
	})
	t.Run("leadership lost after accept", func(t *testing.T) {
		leader.asyncPropose = func(context.Context, *clusterraft.Group, []byte) (func(context.Context) ([]byte, error), error) {
			return func(context.Context) ([]byte, error) { return nil, clusterraft.ErrLeadershipLost }, nil
		}
		wait, err := follower.submitOrderedRoute(context.Background(), 1, []byte("cmd"), local(follower))
		require.NoError(t, err)
		_, err = wait(context.Background())
		require.ErrorIs(t, err, ErrUncertain)
	})
	t.Run("dropped before the log after accept is retryable", func(t *testing.T) {
		leader.asyncPropose = func(context.Context, *clusterraft.Group, []byte) (func(context.Context) ([]byte, error), error) {
			return func(context.Context) ([]byte, error) { return nil, clusterraft.ErrNotProposed }, nil
		}
		wait, err := follower.submitOrderedRoute(context.Background(), 1, []byte("cmd"), local(follower))
		require.NoError(t, err)
		_, err = wait(context.Background())
		require.ErrorIs(t, err, ErrUnavailable)
		require.NotErrorIs(t, err, ErrUncertain)
	})
	t.Run("a follower redirects its own start", func(t *testing.T) {
		started, err := follower.startAsync(context.Background(), 1, []byte("cmd"))
		require.NoError(t, err)
		require.Nil(t, started.accepted)
		require.Equal(t, redirect, started.refusal.code)
		require.Equal(t, leader.cfg.Peer.ID, started.refusal.leader)
	})
	t.Run("a group without an asynchronous propose is served synchronously", func(t *testing.T) {
		leader.asyncPropose = func(context.Context, *clusterraft.Group, []byte) (func(context.Context) ([]byte, error), error) {
			return nil, errAsyncUnsupported
		}
		openQueueSession(t, leader, "fallback")
		data, err := clusterqueue.EncodePublishCommand("fallback", 0, clusterqueue.PublishRecord{Body: []byte("via fallback")})
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		wait, err := follower.submitOrderedRoute(ctx, 1, data, local(follower))
		require.NoError(t, err)
		body, err := wait(context.Background())
		require.NoError(t, err)
		require.NotEmpty(t, body, "the synchronous Submit committed the publish")
		_, err = leader.startAsync(ctx, 1, data)
		require.ErrorIs(t, err, clusterwire.ErrAsyncUnsupported)
	})
}

func TestCommandAsyncRejectsMalformedAndUnknownShards(t *testing.T) {
	node := &Node{cfg: Config{Shards: 2}}
	_, err := node.CommandAsync(context.Background(), []byte{1, 2, 3})
	require.Error(t, err)
	_, err = node.CommandAsync(context.Background(), append(make([]byte, 7), 9))
	require.ErrorContains(t, err, "invalid shard ID")
}

func TestStartAsyncRefusesBeforeTheLog(t *testing.T) {
	node := &Node{cfg: Config{Shards: 2}}
	started, err := node.startAsync(context.Background(), 1, []byte("cmd"))
	require.NoError(t, err)
	require.Nil(t, started.accepted)
	require.Equal(t, unavailable, started.refusal.code, "a node without the group proposed nothing")

	started, err = node.startAsync(context.Background(), 1, []byte{5, byte(clusterqueue.PublishMessage), 1, 0, 0, 0, 0, 0, 0, 0, 0})
	require.NoError(t, err)
	require.Nil(t, started.accepted)
	require.Equal(t, committed, started.refusal.code)
	require.Equal(t, clusterqueue.InvalidCommandReply(), started.refusal.body, "a command the node cannot apply is refused with the invalid reply")
}

func TestFinalResultMapsEveryReplyCode(t *testing.T) {
	body, err := finalResult(reply{body: []byte("b")})
	require.NoError(t, err)
	require.Equal(t, []byte("b"), body)
	_, err = finalResult(reply{code: busy})
	require.ErrorIs(t, err, clusterraft.ErrBusy)
	_, err = finalResult(reply{code: quotaPressure})
	require.ErrorIs(t, err, clusterraft.ErrQuotaPressure)
	_, err = finalResult(reply{code: redirect})
	require.ErrorIs(t, err, ErrUnavailable)
	_, err = finalResult(reply{code: unavailable})
	require.ErrorIs(t, err, ErrUnavailable)
	_, err = finalResult(reply{code: oversize})
	require.ErrorIs(t, err, clusterraft.ErrTooLarge)
	_, err = finalResult(reply{code: uncertain})
	require.ErrorIs(t, err, ErrUncertain)
}

// Cancelling a follower's wait tears the stream down, which cancels the context
// the leader's wait runs under, so the leader abandons the pending entry.
func TestOrderedSubmitWaitCancelReachesTheLeadersWait(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 256<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader, follower := c.nodes[leaderIndex], c.nodes[1-leaderIndex]
	abandoned := make(chan error, 1)
	leader.asyncPropose = func(context.Context, *clusterraft.Group, []byte) (func(context.Context) ([]byte, error), error) {
		return func(ctx context.Context) ([]byte, error) {
			<-ctx.Done()
			abandoned <- ctx.Err()
			return nil, ctx.Err()
		}, nil
	}
	wait, err := follower.SubmitOrdered(context.Background(), "q", []byte("cmd"))
	require.NoError(t, err)
	stop, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = wait(stop)
	require.ErrorIs(t, err, ErrUncertain)
	select {
	case <-abandoned:
	case <-time.After(10 * time.Second):
		t.Fatal("the leader's wait kept running after the follower stopped waiting")
	}
}
