package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// projectionShard is one data shard as a gateway sees it: the leader's machine, which answers
// every command and fenced read, and the gateway's own replica, which receives the leader's
// entries unless the test holds them back.
type projectionShard struct {
	leader, local *ClusterMachine
	hold          bool
	held          [][]byte
}

// projectionCluster is a gateway node's cluster with a fixed placement of exchanges on shards.
type projectionCluster struct {
	mu              sync.Mutex
	views           *ExchangeProjection
	shards          map[uint64]*projectionShard
	place           map[string]uint64 // exchange name -> shard; anything else lives on shard 1
	hosted, running bool
	queries         atomic.Int64
	// queryGate, when set, holds every fenced read until it closes.
	queryGate chan struct{}
}

func newProjectionCluster(shards ...uint64) *projectionCluster {
	c := &projectionCluster{views: NewExchangeProjection(), shards: make(map[uint64]*projectionShard),
		place: make(map[string]uint64), hosted: true, running: true}
	for _, id := range shards {
		c.shards[id] = &projectionShard{leader: NewClusterMachine(), local: c.views.Attach(id, NewClusterMachine())}
	}
	return c
}

func (c *projectionCluster) shardOf(key string) uint64 {
	if id, ok := c.place[key[len(exchangeShardKey("")):]]; ok {
		return id
	}
	return 1
}

func (c *projectionCluster) Submit(_ context.Context, key string, data []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	shard := c.shards[c.shardOf(key)]
	reply, err := shard.leader.ApplyCommitted(data, true)
	if shard.hold {
		shard.held = append(shard.held, data)
	} else if _, err := shard.local.ApplyCommitted(data, false); err != nil {
		return nil, err
	}
	return reply, err
}

func (c *projectionCluster) Query(ctx context.Context, key string, data []byte) ([]byte, error) {
	if c.queryGate != nil {
		select {
		case <-c.queryGate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries.Add(1)
	return c.shards[c.shardOf(key)].leader.Query(data)
}

func (c *projectionCluster) LocalReplica(key string) (shard uint64, hosted, running bool) {
	return c.shardOf(key), c.hosted, c.running
}

func (c *projectionCluster) ShardViews() any { return c.views }

// holdAppends stops the gateway's replica of shard from receiving the leader's entries.
func (c *projectionCluster) holdAppends(shard uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.shards[shard].hold = true
}

// deliverAppends hands the replica everything held back, in order.
func (c *projectionCluster) deliverAppends(t *testing.T, shard uint64) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.shards[shard]
	for _, data := range s.held {
		_, err := s.local.ApplyCommitted(data, false)
		require.NoError(t, err)
	}
	s.hold, s.held = false, nil
}

// elsewhere applies a command through another node: the leader has it, this gateway returned
// no reply for it, and its replica gets it like any other entry.
//
//nolint:gocritic // hugeParam: every caller builds the command inline by value; a pointer would need a temporary at each.
func (c *projectionCluster) elsewhere(t *testing.T, name string, request clusterExchangeCommand) {
	t.Helper()
	request.Name = name
	_, err := c.Submit(context.Background(), exchangeShardKey(name), exchangeEntry(t, request))
	require.NoError(t, err)
}

func directExchange(name string) clusterExchangeCommand {
	return clusterExchangeCommand{Kind: exchangeDeclare, Exchange: clusterExchange{Name: name, Type: "direct", Durable: true}}
}

// bindTo binds queue on key "k", the key every test routes with.
func bindTo(queue string) clusterExchangeCommand {
	return clusterExchangeCommand{Kind: exchangeBind, Binding: clusterBinding{Target: clusterTarget{Queue: queue, Incarnation: 1}, Key: "k"}}
}

// unbindFrom removes queue's binding on key "k".
func unbindFrom(queue string) clusterExchangeCommand {
	request := bindTo(queue)
	request.Kind = exchangeUnbind
	return request
}

// bindExchangeTo binds the exchange to destination on key "k".
func bindExchangeTo(destination string) clusterExchangeCommand {
	return clusterExchangeCommand{Kind: exchangeBindEx, ExchangeBinding: clusterExchangeBinding{Destination: destination, Key: "k"}}
}

//nolint:gocritic // hugeParam: every caller builds the command inline by value; a pointer would need a temporary at each.
func mustExchange(t *testing.T, b *ClusterBroker, name string, request clusterExchangeCommand) clusterExchangeReply {
	t.Helper()
	reply, err := b.exchange(context.Background(), name, request)
	require.NoError(t, err)
	return reply
}

func routed(t *testing.T, b *ClusterBroker, name, key string) []clusterTarget {
	t.Helper()
	targets, err := b.route(context.Background(), name, key, nil)
	require.NoError(t, err)
	return targets
}

func queueTargets(names ...string) []clusterTarget {
	targets := make([]clusterTarget, 0, len(names))
	for _, name := range names {
		targets = append(targets, clusterTarget{Queue: name, Incarnation: 1})
	}
	return targets
}

// T1. RED on mutant M1 (ApplyCommitted does not publish after a change).
func TestExchangeProjectionFollowsEveryAppliedChange(t *testing.T) {
	views := NewExchangeProjection()
	m := views.Attach(7, NewClusterMachine())
	slot := views.slot(7)
	require.Equal(t, uint64(0), slot.view.Load().rev, "a new replica publishes its empty state")
	apply := func(name string, request clusterExchangeCommand) clusterExchangeReply {
		request.Name = name
		raw, err := m.ApplyCommitted(exchangeEntry(t, request), true)
		require.NoError(t, err)
		var reply clusterExchangeReply
		require.NoError(t, unmarshalExchange(&reply, raw))
		return reply
	}
	autoDelete := directExchange("auto")
	autoDelete.Exchange.AutoDelete = true
	steps := []struct {
		label, name string
		request     clusterExchangeCommand
		changes     bool
		check       func(map[string]clusterExchange)
	}{
		{"declare", "x", directExchange("x"), true, func(v map[string]clusterExchange) { require.Contains(t, v, "x") }},
		{"declare again", "x", directExchange("x"), false, nil},
		{"bind", "x", bindTo("q"), true, func(v map[string]clusterExchange) { require.Len(t, v["x"].Bindings, 1) }},
		{"bind again", "x", bindTo("q"), false, nil},
		{"describe", "x", clusterExchangeCommand{Kind: exchangeDescribe}, false, nil},
		{"bind missing", "nope", bindTo("q"), false, nil},
		{"bind exchange", "x", bindExchangeTo("y"), true, func(v map[string]clusterExchange) { require.Len(t, v["x"].ExchangeBindings, 1) }},
		{"unbind", "x", unbindFrom("q"), true, func(v map[string]clusterExchange) { require.Empty(t, v["x"].Bindings) }},
		{"bind for prune", "x", bindTo("q2"), true, nil},
		{"prune", "x", clusterExchangeCommand{Kind: exchangePrune, Prune: queueTargets("q2")}, true, func(v map[string]clusterExchange) { require.Empty(t, v["x"].Bindings) }},
		{"declare auto-delete", "auto", autoDelete, true, nil},
		{"bind auto-delete", "auto", bindTo("q"), true, nil},
		{"unbind deletes it", "auto", unbindFrom("q"), true, func(v map[string]clusterExchange) { require.NotContains(t, v, "auto") }},
		{"delete", "x", clusterExchangeCommand{Kind: exchangeDelete}, true, func(v map[string]clusterExchange) { require.Empty(t, v) }},
	}
	rev := uint64(0)
	for _, step := range steps {
		reply := apply(step.name, step.request)
		if step.changes {
			rev++
		}
		view := slot.view.Load()
		require.Equal(t, rev, view.rev, "%s: the view's revision", step.label)
		require.Equal(t, rev, reply.Rev, "%s: every reply carries the shard's revision", step.label)
		if step.check != nil {
			step.check(view.exchanges)
		}
	}

	// A restore through RestoreRefs replaces the view with the snapshot's state and revision,
	// and the restored machine still publishes.
	apply("kept", directExchange("kept"))
	snapshot := captureShardSnapshot(t, m)
	apply("later", directExchange("later"))
	require.NoError(t, m.RestoreRefs(snapshot, nil, nil))
	view := slot.view.Load()
	require.Equal(t, rev+1, view.rev)
	require.Contains(t, view.exchanges, "kept")
	require.NotContains(t, view.exchanges, "later")
	apply("after", directExchange("after"))
	require.Equal(t, rev+2, slot.view.Load().rev, "the restored machine kept its projection")
	require.Contains(t, slot.view.Load().exchanges, "after")
}

// T2. RED on mutant M2 (localExchange never answers: every read is fenced).
func TestPublishRouteReadsNoFencedExchangeOnceSeeded(t *testing.T) {
	c := newProjectionCluster(1)
	b := NewClusterBroker(c)
	mustExchange(t, b, "direct", directExchange("direct"))
	mustExchange(t, b, "direct", bindTo("q"))
	withAlternate := directExchange("primary")
	withAlternate.Exchange.Arguments = clusterArguments(t, map[string]interface{}{"alternate-exchange": "direct"})
	mustExchange(t, b, "primary", withAlternate)
	mustExchange(t, b, "hop", directExchange("hop"))
	mustExchange(t, b, "hop", bindExchangeTo("direct"))

	fenced := NewClusterBroker(&fencedOnly{c})
	before := c.queries.Load()
	for range 1000 {
		for _, name := range []string{"direct", "primary", "hop"} {
			require.Equal(t, queueTargets("q"), routed(t, b, name, "k"))
		}
	}
	require.Equal(t, int64(0), c.queries.Load()-before, "a seeded gateway routes without one fenced read")
	require.Equal(t, uint64(5000), b.ExchangeRouteReads()["local"], "direct 1, primary 2, hop 2 reads per round")
	for _, name := range []string{"direct", "primary", "hop"} {
		require.Equal(t, routed(t, fenced, name, "k"), routed(t, b, name, "k"), "%s: same targets as the fenced path", name)
	}
	require.Equal(t, queueTargets(), routed(t, b, "direct", "other"))
}

// fencedOnly hides the projection, leaving the broker on today's fenced read.
type fencedOnly struct{ c *projectionCluster }

func (f *fencedOnly) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	return f.c.Submit(ctx, key, data)
}
func (f *fencedOnly) Query(ctx context.Context, key string, data []byte) ([]byte, error) {
	return f.c.Query(ctx, key, data)
}

func clusterArguments(t *testing.T, args map[string]interface{}) []byte {
	t.Helper()
	wire, err := protocol.EncodeCanonicalFieldTable(args)
	require.NoError(t, err)
	return wire
}

// T3. The gateway's replica is held behind the leader, as a follower whose inbound appends
// have not arrived. Whatever reply the gateway returned, a later publish on it routes with
// that reply's state. RED on mutant M3 (raise only seeds an unset floor) for bind, unbind,
// delete and the second connection; RED on mutant M4 (only a reply that changed state
// carries Rev) for the duplicate bind, the idempotent redeclare and the passive declare.
func TestPublishOnGatewaySeesEveryReplyItReturned(t *testing.T) {
	type gateway struct {
		c     *projectionCluster
		b     *ClusterBroker
		other *ClusterBroker // a second connection's broker on the same node
	}
	open := func(t *testing.T) gateway {
		c := newProjectionCluster(1)
		g := gateway{c: c, b: NewClusterBroker(c), other: NewClusterBroker(c)}
		mustExchange(t, g.b, "x", directExchange("x"))
		mustExchange(t, g.b, "x", bindTo("old"))
		require.Equal(t, queueTargets("old"), routed(t, g.b, "x", "k"))
		c.holdAppends(1)
		return g
	}
	// settled delivers the held entries and requires the gateway to route locally again.
	settled := func(t *testing.T, g gateway, want []clusterTarget) {
		g.c.deliverAppends(t, 1)
		before := g.c.queries.Load()
		require.Equal(t, want, routed(t, g.b, "x", "k"))
		require.Equal(t, int64(0), g.c.queries.Load()-before, "caught up, the gateway routes locally again")
	}
	t.Run("bind", func(t *testing.T) {
		g := open(t)
		mustExchange(t, g.b, "x", bindTo("new"))
		require.Equal(t, queueTargets("old", "new"), routed(t, g.b, "x", "k"))
		require.Equal(t, uint64(1), g.b.ExchangeRouteReads()["floor"])
		settled(t, g, queueTargets("old", "new"))
	})
	t.Run("bind seen by another connection on the node", func(t *testing.T) {
		g := open(t)
		mustExchange(t, g.b, "x", bindTo("new"))
		require.Equal(t, queueTargets("old", "new"), routed(t, g.other, "x", "k"))
	})
	t.Run("unbind", func(t *testing.T) {
		g := open(t)
		mustExchange(t, g.b, "x", unbindFrom("old"))
		require.Equal(t, queueTargets(), routed(t, g.b, "x", "k"))
		settled(t, g, queueTargets())
	})
	t.Run("delete", func(t *testing.T) {
		g := open(t)
		mustExchange(t, g.b, "x", clusterExchangeCommand{Kind: exchangeDelete})
		_, err := g.b.route(context.Background(), "x", "k", nil)
		require.ErrorIs(t, err, interfaces.ErrExchangeNotFound, "after delete-ok the node never routes on the old record")
		require.ErrorIs(t, CheckPublishExchange(g.b, "x"), interfaces.ErrExchangeNotFound)
	})
	t.Run("duplicate bind", func(t *testing.T) {
		g := open(t)
		g.c.elsewhere(t, "x", bindTo("new"))
		require.Equal(t, queueTargets("old"), routed(t, g.b, "x", "k"), "another node's bind is not this node's yet")
		mustExchange(t, g.b, "x", bindTo("new"))
		require.Equal(t, queueTargets("old", "new"), routed(t, g.b, "x", "k"))
		settled(t, g, queueTargets("old", "new"))
	})
	t.Run("idempotent redeclare", func(t *testing.T) {
		g := open(t)
		g.c.elsewhere(t, "x", clusterExchangeCommand{Kind: exchangeDelete})
		g.c.elsewhere(t, "x", directExchange("x"))
		mustExchange(t, g.b, "x", directExchange("x"))
		require.Equal(t, queueTargets(), routed(t, g.b, "x", "k"), "the redeclared exchange has no binding")
	})
	t.Run("passive declare", func(t *testing.T) {
		g := open(t)
		g.c.elsewhere(t, "x", unbindFrom("old"))
		require.NoError(t, g.b.ExchangeDeclarePassive("x"))
		require.Equal(t, queueTargets(), routed(t, g.b, "x", "k"))
	})
	t.Run("error reply", func(t *testing.T) {
		g := open(t)
		g.c.elsewhere(t, "x", unbindFrom("old"))
		_, err := g.b.exchange(context.Background(), "x", clusterExchangeCommand{Kind: exchangeDeclare,
			Exchange: clusterExchange{Name: "x", Type: "fanout"}})
		require.Error(t, err, "an inequivalent declare")
		require.Equal(t, queueTargets(), routed(t, g.b, "x", "k"))
	})
}

// T4 and the restart case. Each fenced read is counted under its reason, and the outcome is
// the leader's. RED on mutant M5 (an unset floor counts as revision 0) for the restarted
// replica and the recreated replica; RED on mutant M2' (the hosted, running and restoring
// checks are dropped) for the no-replica, stopped and restoring cases.
func TestPublishRouteFallsBackToFencedReadByReason(t *testing.T) {
	reads := func(b *ClusterBroker, reason string) uint64 { return b.ExchangeRouteReads()[reason] }
	seeded := func(t *testing.T) (*projectionCluster, *ClusterBroker) {
		c := newProjectionCluster(1)
		b := NewClusterBroker(c)
		mustExchange(t, b, "x", directExchange("x"))
		mustExchange(t, b, "x", bindTo("q"))
		return c, b
	}
	t.Run("node hosts no replica", func(t *testing.T) {
		c, b := seeded(t)
		c.hosted = false
		c.holdAppends(1)
		c.elsewhere(t, "x", bindTo("q2"))
		require.Equal(t, queueTargets("q", "q2"), routed(t, b, "x", "k"))
		require.Equal(t, uint64(1), reads(b, "no_replica"))
	})
	t.Run("node never had the shard", func(t *testing.T) {
		c := newProjectionCluster(1)
		c.place["far"] = 2
		c.shards[2] = &projectionShard{leader: NewClusterMachine(), local: NewClusterMachine()}
		b := NewClusterBroker(c)
		mustExchange(t, b, "far", directExchange("far"))
		mustExchange(t, b, "far", bindTo("q"))
		require.Equal(t, queueTargets("q"), routed(t, b, "far", "k"))
		require.Equal(t, uint64(1), reads(b, "no_replica"))
		require.Equal(t, uint64(0), reads(b, "local"))
	})
	t.Run("replica stopped", func(t *testing.T) {
		c, b := seeded(t)
		c.running = false
		c.holdAppends(1)
		c.elsewhere(t, "x", bindTo("q2"))
		require.Equal(t, queueTargets("q", "q2"), routed(t, b, "x", "k"))
		require.Equal(t, uint64(1), reads(b, "not_fresh"))
	})
	t.Run("replica restoring", func(t *testing.T) {
		c, b := seeded(t)
		slot := c.views.slot(1)
		view := slot.view.Swap(nil) // what restore does while it replaces the state
		c.holdAppends(1)
		c.elsewhere(t, "x", bindTo("q2"))
		require.Equal(t, queueTargets("q", "q2"), routed(t, b, "x", "k"))
		require.Equal(t, uint64(1), reads(b, "not_fresh"))
		slot.view.Store(view)
	})
	t.Run("restarted replica before it caught up", func(t *testing.T) {
		c, _ := seeded(t)
		// The process restarts: a new machine replays its own log, which ends before the
		// unbind another node made while it was down. Nothing has told the new process so.
		snapshot := captureShardSnapshot(t, c.shards[1].local)
		c.elsewhere(t, "x", bindTo("q2"))
		c.elsewhere(t, "x", unbindFrom("q"))
		c.views = NewExchangeProjection()
		c.shards[1].local = c.views.Attach(1, NewClusterMachine())
		require.NoError(t, c.shards[1].local.RestoreRefs(snapshot, nil, nil))
		c.holdAppends(1)
		b := NewClusterBroker(c)
		require.Equal(t, queueTargets("q2"), routed(t, b, "x", "k"), "the first read after a restart is fenced")
		require.Equal(t, uint64(1), reads(b, "unseeded"))
		require.Equal(t, queueTargets("q2"), routed(t, b, "x", "k"), "and it stays fenced until the replica reaches that read")
		require.Equal(t, uint64(1), reads(b, "floor"))
		require.Equal(t, uint64(0), reads(b, "local"))
	})
	t.Run("replica removed and added again", func(t *testing.T) {
		c, b := seeded(t)
		require.Equal(t, queueTargets("q"), routed(t, b, "x", "k"))
		require.Equal(t, uint64(1), reads(b, "local"))
		c.shards[1].local = c.views.Attach(1, NewClusterMachine()) // an empty replica, not caught up
		c.holdAppends(1)
		require.Equal(t, queueTargets("q"), routed(t, b, "x", "k"), "the old replica's view and floor are gone")
		require.Equal(t, uint64(1), reads(b, "unseeded"))
		require.Equal(t, queueTargets("q"), routed(t, b, "x", "k"))
		require.Equal(t, uint64(1), reads(b, "floor"))
	})
	t.Run("missing is only ever a fenced answer", func(t *testing.T) {
		_, b := seeded(t)
		_, err := b.route(context.Background(), "nope", "k", nil)
		require.ErrorIs(t, err, interfaces.ErrExchangeNotFound)
		require.Equal(t, uint64(1), reads(b, "missing"))
		require.Equal(t, queueTargets(), routed(t, b, "amq.direct", "k"), "a builtin exchange is never missing")
		require.Equal(t, uint64(1), reads(b, "local"))
	})
}

// R1. The destination of an exchange-to-exchange binding lives on another shard, and this
// node's replica of that shard has not received its declare. The publish must route through
// it, and above all must not prune the binding. RED on mutant M6 (the local view answers
// missing).
func TestPublishKeepsExchangeBindingWhenDestinationShardLags(t *testing.T) {
	for _, path := range []string{"route", "burst"} {
		t.Run(path, func(t *testing.T) {
			c := newProjectionCluster(1, 2)
			c.place["dst"], c.place["seed"] = 2, 2
			b := NewClusterBroker(c)
			mustExchange(t, b, "seed", directExchange("seed")) // shard 2's floor is set and its view current
			c.holdAppends(2)
			c.elsewhere(t, "dst", directExchange("dst"))
			c.elsewhere(t, "dst", bindTo("q"))
			mustExchange(t, b, "src", directExchange("src"))
			c.elsewhere(t, "src", bindExchangeTo("dst"))
			require.NotContains(t, c.views.slot(2).view.Load().exchanges, "dst", "this node has not applied the declare")

			if path == "route" {
				require.Equal(t, queueTargets("q"), routed(t, b, "src", "k"))
			} else {
				burst := &clusterPublishBurst{broker: b}
				src := c.views.slot(1).view.Load().exchanges["src"]
				targets, perMessage, err := burst.routeClusterBurstExchange(context.Background(), src, "k", nil)
				require.NoError(t, err)
				require.False(t, perMessage)
				require.Equal(t, queueTargets("q"), targets)
			}
			require.Equal(t, uint64(1), b.ExchangeRouteReads()["missing"], "the destination was confirmed by a fenced read")
			require.Len(t, c.shards[1].leader.exchanges["src"].ExchangeBindings, 1, "the binding survives a lagging node's publish")

			// A destination the leader says is gone is pruned, as before.
			mustExchange(t, b, "dst", clusterExchangeCommand{Kind: exchangeDelete})
			require.Equal(t, queueTargets(), routed(t, b, "src", "k"))
			require.Empty(t, c.shards[1].leader.exchanges["src"].ExchangeBindings)
		})
	}
}

// T6 and R4. RED on mutant M7 (restore drops the snapshot's revision) and on mutant M8 (the
// snapshot format stays 2).
func TestExchangeRevisionIsTheSameOnEveryReplica(t *testing.T) {
	replayed, restored := NewClusterMachine(), NewClusterMachine()
	apply := func(m *ClusterMachine, name string, request clusterExchangeCommand) {
		request.Name = name
		_, err := m.ApplyCommitted(exchangeEntry(t, request), false)
		require.NoError(t, err)
	}
	apply(replayed, "x", directExchange("x"))
	apply(replayed, "x", bindTo("q"))
	apply(replayed, "x", bindTo("q")) // changes nothing
	apply(replayed, "y", directExchange("y"))
	snapshot := captureShardSnapshot(t, replayed)
	require.NoError(t, restored.RestoreRefs(snapshot, nil, nil))
	for _, m := range []*ClusterMachine{replayed, restored} {
		apply(m, "y", clusterExchangeCommand{Kind: exchangeDelete})
		apply(m, "x", unbindFrom("q"))
	}
	require.Equal(t, uint64(5), replayed.exchangeRev)
	require.Equal(t, replayed.exchangeRev, restored.exchangeRev, "a restored replica and a replaying one agree")
	require.Equal(t, replayed.exchanges, restored.exchanges)

	require.Equal(t, byte(3), snapshot[0])
	old := shardSnapshotWith(t, 2, rawExchangeSnapshot("a"))
	err := NewClusterMachine().RestoreRefs(old, nil, nil)
	require.ErrorContains(t, err, "format 2", "a snapshot without a revision is refused, never defaulted")
}

// R5. Routing reads a view's records while apply replaces them. Run with -race. RED on mutant
// M9 (unbind edits the published binding slice in place).
func TestExchangeViewRouteRacesBindUnbindPrune(t *testing.T) {
	c := newProjectionCluster(1)
	b := NewClusterBroker(c)
	mustExchange(t, b, "x", directExchange("x"))
	for _, queue := range []string{"a", "b", "c", "d"} {
		mustExchange(t, b, "x", bindTo(queue))
	}
	local := c.shards[1].local
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				exchange, source := b.localExchange("x")
				if source != routeReadLocal {
					t.Error("the seeded gateway must route locally")
					return
				}
				if _, err := routeClusterExchange(exchange, "k", nil); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	apply := func(request clusterExchangeCommand) {
		request.Name = "x"
		_, err := local.ApplyCommitted(exchangeEntry(t, request), false)
		require.NoError(t, err)
	}
	for range 2000 {
		apply(unbindFrom("a"))
		apply(bindTo("a"))
		apply(clusterExchangeCommand{Kind: exchangePrune, Prune: queueTargets("b")})
		apply(bindTo("b"))
		apply(bindExchangeTo("y"))
		apply(clusterExchangeCommand{Kind: exchangeUnbindEx, ExchangeBinding: clusterExchangeBinding{Destination: "y", Key: "k"}})
	}
	close(done)
	wg.Wait()
}

// T8. The route read of a named direct exchange, answered by the projection.
func BenchmarkRouteReadNamedExchange(b *testing.B) {
	c := newProjectionCluster(1)
	broker := NewClusterBroker(c)
	if _, err := broker.exchange(context.Background(), "bench", directExchange("bench")); err != nil {
		b.Fatal(err)
	}
	if _, err := broker.exchange(context.Background(), "bench", bindTo("q")); err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := broker.describeForPublish(ctx, "bench"); err != nil {
			b.Fatal(err)
		}
	}
	if c.queries.Load() != 0 {
		b.Fatal("the benchmark must not take the fenced read")
	}
}

// R5. What one bind costs the apply path, under the group lock, on a shard that already holds
// the most exchanges it may: the projection copies the shard's map of records once.
func BenchmarkExchangeBindOnFullShard(b *testing.B) {
	for _, attached := range []bool{false, true} {
		name := "detached"
		if attached {
			name = "projected"
		}
		b.Run(name, func(b *testing.B) {
			m := NewClusterMachine()
			if attached {
				m = NewExchangeProjection().Attach(1, m)
			}
			apply := func(name string, request clusterExchangeCommand) {
				request.Name = name
				data, err := exchangeRequest(request)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := m.ApplyCommitted(data, false); err != nil {
					b.Fatal(err)
				}
			}
			for i := range maxClusterExchanges {
				name := "exchange-" + string(rune('a'+i%26)) + string(rune('a'+i/26%26)) + string(rune('a'+i/676))
				apply(name, directExchange(name))
			}
			require.Len(b, m.exchanges, maxClusterExchanges)
			bind, unbind := bindTo("q"), unbindFrom("q")
			b.ReportAllocs()
			for b.Loop() {
				apply("exchange-aaa", bind)
				apply("exchange-aaa", unbind)
			}
		})
	}
}

// A dead-letter round that stops waiting for a fenced exchange read leaves the read going, and
// a later round takes its answer. That answer must not outlive its use: the rounds in between
// route on the local copy, the bindings change, and once the local copy cannot answer again
// (here the replica restarts) the next fenced read must carry the new bindings, not the parked
// answer from before the change.
func TestDeadLetterReadIsDroppedOnceTheLocalCopyAnswers(t *testing.T) {
	c := newProjectionCluster(1)
	b := NewClusterBroker(c)
	mustExchange(t, b, "dlx", directExchange("dlx"))
	mustExchange(t, b, "dlx", bindTo("old"))

	c.running = false // the replica restarts: the round takes the fenced read
	c.queryGate = make(chan struct{})
	gaveUp, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := b.describeForDeadLetter(context.Background(), gaveUp, "dlx")
	require.ErrorIs(t, err, context.Canceled, "the round stops waiting for the held read")
	b.deadLetterReads.mu.Lock()
	read := b.deadLetterReads.inFlight["dlx"]
	b.deadLetterReads.mu.Unlock()
	require.NotNil(t, read, "the read goes on after its round")
	close(c.queryGate)
	<-read.done
	c.queryGate = nil

	c.running = true // the replica is back: rounds route on the local copy
	reply, err := b.describeForDeadLetter(context.Background(), context.Background(), "dlx")
	require.NoError(t, err)
	require.Equal(t, queueTargets("old"), bindingTargets(&reply.Exchange))
	mustExchange(t, b, "dlx", bindTo("new"))
	mustExchange(t, b, "dlx", unbindFrom("old"))

	c.running = false // and restarts again
	queries := c.queries.Load()
	reply, err = b.describeForDeadLetter(context.Background(), context.Background(), "dlx")
	require.NoError(t, err)
	require.Equal(t, queries+1, c.queries.Load(), "the round reads the exchange afresh")
	require.Equal(t, queueTargets("new"), bindingTargets(&reply.Exchange), "the dead letter routes on the bindings it has now")
}

// On a node with no replica of the exchange's shard every round takes the fenced read. An answer
// that a round stopped waiting for is taken by a later round within
// clusterDeadLetterReadRetention, so a fence slower than any round's wait still routes; past it,
// the answer is too old to route on and a fresh read starts.
func TestDeadLetterReadAnswerExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newProjectionCluster(1)
		c.hosted = false
		b := NewClusterBroker(c)
		mustExchange(t, b, "dlx", directExchange("dlx"))
		mustExchange(t, b, "dlx", bindTo("old"))

		park := func() {
			t.Helper()
			c.queryGate = make(chan struct{})
			gaveUp, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := b.describeForDeadLetter(context.Background(), gaveUp, "dlx")
			require.ErrorIs(t, err, context.Canceled)
			close(c.queryGate)
			synctest.Wait() // the read finishes and parks its answer
			c.queryGate = nil
		}

		park()
		mustExchange(t, b, "dlx", bindTo("new"))
		time.Sleep(clusterDeadLetterReadRetention)
		queries := c.queries.Load()
		reply, err := b.describeForDeadLetter(context.Background(), context.Background(), "dlx")
		require.NoError(t, err)
		require.Equal(t, queries, c.queries.Load(), "an answer within the retention is taken, not read again")
		require.Equal(t, queueTargets("old"), bindingTargets(&reply.Exchange))

		park()
		time.Sleep(clusterDeadLetterReadRetention + time.Nanosecond)
		queries = c.queries.Load()
		reply, err = b.describeForDeadLetter(context.Background(), context.Background(), "dlx")
		require.NoError(t, err)
		require.Equal(t, queries+1, c.queries.Load(), "an answer past the retention is read afresh")
		require.Equal(t, queueTargets("old", "new"), bindingTargets(&reply.Exchange))
	})
}

func bindingTargets(e *clusterExchange) []clusterTarget {
	targets := make([]clusterTarget, 0, len(e.Bindings))
	for _, binding := range e.Bindings {
		targets = append(targets, binding.Target)
	}
	return targets
}
