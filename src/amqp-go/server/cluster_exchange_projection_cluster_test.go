package server

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// heldLink stands in front of one node's peer listener. While held it delivers nothing to
// the node, so the node receives no append from its leader, and what the node sends is
// untouched: it still reaches the leader as a gateway and gets its replies.
type heldLink struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	open     chan struct{} // closed while bytes flow
}

func newHeldLink(t *testing.T, target string) *heldLink {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	link := &heldLink{listener: listener, target: target, open: make(chan struct{})}
	close(link.open)
	t.Cleanup(func() {
		link.release()
		_ = listener.Close()
	})
	go link.accept()
	return link
}

func (l *heldLink) accept() {
	for {
		in, err := l.listener.Accept()
		if err != nil {
			return
		}
		out, err := net.Dial("tcp", l.target)
		if err != nil {
			_ = in.Close()
			continue
		}
		go func() {
			defer in.Close()
			defer out.Close()
			buffer := make([]byte, 64<<10)
			for {
				n, err := in.Read(buffer)
				if n > 0 {
					l.mu.Lock()
					open := l.open
					l.mu.Unlock()
					<-open
					if _, err := out.Write(buffer[:n]); err != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}()
		go func() {
			defer in.Close()
			defer out.Close()
			buffer := make([]byte, 64<<10)
			for {
				n, err := out.Read(buffer)
				if n > 0 {
					if _, err := in.Write(buffer[:n]); err != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}()
	}
}

func (l *heldLink) hold() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.open = make(chan struct{})
}

func (l *heldLink) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-l.open:
	default:
		close(l.open)
	}
}

// T3, T5 and T8 on three real nodes with one data shard, so the exchange shares its shard
// with the queues being published to. The gateway under test is a follower of that shard.
// Subtests run in order on one cluster. RED on mutant M2 for the steady state (every read
// fenced), on mutant M3 for every held case (the floor is not raised by a later reply).
func TestFollowerGatewayRoutesOnItsProjection(t *testing.T) {
	const replicas = 3
	const exchangeName, key = "projection-source", "accepted"
	shardKey := exchangeShardKey(exchangeName)
	nodes, views, links, preferred := openProjectionFollowerCluster(t, replicas, shardKey)
	follower := int(preferred % replicas)
	require.NotEqual(t, int(preferred-1), follower)
	shard, hosted, running := nodes[follower].LocalReplica(shardKey)
	require.True(t, hosted && running)
	slot := views[follower].slot(shard)
	require.NotNil(t, slot)
	leaderSlot := views[preferred-1].slot(shard)

	gateway := NewClusterBroker(nodes[follower]) // the connection under test
	second := NewClusterBroker(nodes[follower])  // another connection on the same node
	leader := NewClusterBroker(nodes[preferred-1])
	queues := make(map[string]clusterTarget)
	for _, name := range []string{"projection-q1", "projection-q2"} {
		queue, err := gateway.DeclareQueue(name, true, false, false, nil)
		require.NoError(t, err)
		info, err := gateway.describe(context.Background(), queue.Name)
		require.NoError(t, err)
		queues[name] = clusterTarget{Queue: name, Incarnation: info.Incarnation}
	}
	q1, q2 := queues["projection-q1"], queues["projection-q2"]
	require.NoError(t, gateway.DeclareExchange(exchangeName, "direct", true, false, false, nil))
	require.NoError(t, gateway.BindQueue(q1.Queue, exchangeName, key, nil))
	caughtUp := func() bool { return slot.view.Load().rev == leaderSlot.view.Load().rev }
	require.Eventually(t, caughtUp, 10*time.Second, 5*time.Millisecond)
	fencedReads := func() (n uint64) {
		for reason, count := range gateway.ExchangeRouteReads() {
			if reason != "local" {
				n += count
			}
		}
		return n
	}
	depth := func(queue string) uint64 {
		info, err := leader.describe(context.Background(), queue)
		require.NoError(t, err)
		return info.Ready
	}
	publish := func(b *ClusterBroker, exchange, routingKey string) error {
		return b.PublishMessage(exchange, routingKey, &protocol.Message{Exchange: exchange, RoutingKey: routingKey, Body: []byte("m")})
	}
	// heldBehind holds the follower's inbound appends, runs change through the gateway, and
	// requires that the follower's own view did not move: the seam, not the product.
	heldBehind := func(t *testing.T, change func()) {
		t.Helper()
		require.Eventually(t, caughtUp, 10*time.Second, 5*time.Millisecond)
		rev := slot.view.Load().rev
		links[follower].hold()
		change()
		require.Equal(t, rev, slot.view.Load().rev, "the follower must not have received the change")
		require.Greater(t, leaderSlot.view.Load().rev, rev)
	}

	t.Run("steady state takes no fenced read beside a busy queue", func(t *testing.T) {
		require.Equal(t, []clusterTarget{q1}, routed(t, gateway, exchangeName, key))
		before, local := fencedReads(), gateway.ExchangeRouteReads()["local"]
		stop := make(chan struct{})
		var sent atomic.Uint64
		var traffic sync.WaitGroup
		traffic.Add(1)
		go func() { // keeps the shard's log and applied index moving under the reads
			defer traffic.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := publish(leader, "", q2.Queue); err != nil {
					t.Error(err)
					return
				}
				sent.Add(1)
			}
		}()
		for range 5000 {
			if targets, err := gateway.route(context.Background(), exchangeName, key, nil); err != nil || len(targets) != 1 || targets[0] != q1 {
				t.Fatalf("route: %v %v", targets, err)
			}
		}
		close(stop)
		traffic.Wait()
		require.Equal(t, uint64(0), fencedReads()-before, "reads: %v", gateway.ExchangeRouteReads())
		require.Equal(t, uint64(5000), gateway.ExchangeRouteReads()["local"]-local)
		require.Positive(t, sent.Load(), "the queue shard took publishes while the gateway routed")
		require.Equal(t, sent.Load(), depth(q2.Queue))
	})
	t.Run("bind-ok held from the follower", func(t *testing.T) {
		defer links[follower].release()
		heldBehind(t, func() { require.NoError(t, gateway.BindQueue(q2.Queue, exchangeName, key, nil)) })
		require.Equal(t, []clusterTarget{q1, q2}, routed(t, gateway, exchangeName, key))
		require.Equal(t, []clusterTarget{q1, q2}, routed(t, second, exchangeName, key), "another connection on the node")
	})
	t.Run("unbind-ok held from the follower", func(t *testing.T) {
		defer links[follower].release()
		heldBehind(t, func() { require.NoError(t, gateway.UnbindQueue(q1.Queue, exchangeName, key)) })
		require.Equal(t, []clusterTarget{q2}, routed(t, gateway, exchangeName, key))
	})
	t.Run("delete-ok held from the follower while publishes race it", func(t *testing.T) {
		defer links[follower].release()
		start := depth(q2.Queue)
		var accepted atomic.Uint64
		var deleted atomic.Bool
		var publishers sync.WaitGroup
		defer publishers.Wait() // a failed assertion below must not leave publishers behind the test
		for range 4 {
			publishers.Add(1)
			go func() {
				defer publishers.Done()
				publishAcrossDelete(t, func() error { return publish(second, exchangeName, key) }, &deleted, &accepted)
			}()
		}
		heldBehind(t, func() {
			require.NoError(t, gateway.DeleteExchange(exchangeName, false))
			deleted.Store(true)
		})
		require.Contains(t, slot.view.Load().exchanges, exchangeName, "the follower's own copy still holds the exchange")
		for range 100 {
			require.ErrorIs(t, publish(gateway, exchangeName, key), interfaces.ErrExchangeNotFound)
			require.ErrorIs(t, CheckPublishExchange(second, exchangeName), interfaces.ErrExchangeNotFound)
		}
		publishers.Wait()
		require.Equal(t, accepted.Load(), depth(q2.Queue)-start, "every accepted publish is in the queue, and nothing else is")
		links[follower].release()
		require.Eventually(t, caughtUp, 10*time.Second, 5*time.Millisecond)
		require.NotContains(t, slot.view.Load().exchanges, exchangeName)
	})
}

// publishAcrossDelete publishes 500 times while an exchange is deleted. Each publish is
// accepted, counted in accepted, or refused with 404, and none that began after deleted was
// set may be accepted.
func publishAcrossDelete(t *testing.T, publish func() error, deleted *atomic.Bool, accepted *atomic.Uint64) {
	for range 500 {
		after := deleted.Load()
		err := publish()
		switch {
		case err == nil && after:
			t.Error("a publish that began after delete-ok was accepted")
			return
		case err == nil:
			accepted.Add(1)
		case !errors.Is(err, interfaces.ErrExchangeNotFound):
			t.Errorf("a publish ends accepted or with 404, got %v", err)
			return
		}
	}
}

// openProjectionFollowerCluster opens replicas real nodes with one data shard, each behind a
// link the test can hold, and returns once every voter sees the shard's preferred leader.
func openProjectionFollowerCluster(t *testing.T, replicas int, shardKey string) (
	nodes []*cluster.Node, views []*ExchangeProjection, links []*heldLink, preferred uint64,
) {
	t.Helper()
	peers := make([]cluster.Peer, replicas)
	listens := make([]string, replicas)
	links = make([]*heldLink, replicas)
	for i := range peers {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		listens[i] = listener.Addr().String()
		require.NoError(t, listener.Close())
		links[i] = newHeldLink(t, listens[i])
		peers[i] = cluster.Peer{ID: uint64(i + 1), Address: links[i].listener.Addr().String()}
	}
	var secret [32]byte
	_, err := rand.Read(secret[:])
	require.NoError(t, err)
	nodes = make([]*cluster.Node, replicas)
	views = make([]*ExchangeProjection, replicas)
	configs := make([]cluster.Config, replicas)
	for i, peer := range peers {
		views[i] = NewExchangeProjection()
		configs[i] = cluster.Config{
			ClusterID: "exchange-projection", Peer: peer, Seeds: peers, Listen: listens[i],
			Directory: t.TempDir(), Shards: 1, Token: base64.RawURLEncoding.EncodeToString(secret[:]), AllowInsecure: true,
			ShardViews: views[i],
			NewMachine: func(shard uint64) clusterraft.Machine { return views[i].Attach(shard, NewClusterMachine()) },
		}
		require.NoError(t, cluster.Initialize(configs[i]))
	}
	for i := range configs {
		node, err := cluster.Open(configs[i])
		require.NoError(t, err)
		nodes[i] = node
		t.Cleanup(func() { require.NoError(t, node.Close()) })
	}
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			status, expected, ok := node.LocalQueueShardStatus(shardKey)
			if node.Ready() != nil || !ok || status.Leader == 0 || status.Leader != expected || len(status.Voters) != replicas {
				return false
			}
			preferred = expected
		}
		return true
	}, 20*time.Second, 25*time.Millisecond, "the preferred leader must be established at all voters")
	return nodes, views, links, preferred
}
