package server

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"
	"time"
)

// ExchangeProjection is this node's local copy of the exchanges of every data shard it
// replicates, the counterpart of RabbitMQ's rabbit_khepri_exchange projection. Each shard
// machine publishes its exchanges when it applies a change, and a publish routes on that copy
// instead of asking the shard leader for a fenced read.
//
// The copy lags the leader by whatever this node has not applied yet, so a publish may use it
// only at or past the shard's floor: the highest revision any exchange reply has carried
// through this node. That is RabbitMQ's contract. A node that answered declare-ok, bind-ok,
// unbind-ok or delete-ok routes every later publish with that change; other nodes see the
// change when they apply it. The floor starts unset, so the first publish to a shard after
// the process starts, or after the node gets a new replica of it, takes the fenced read.
type ExchangeProjection struct {
	mu     sync.Mutex
	shards atomic.Pointer[map[uint64]*shardExchanges] // replaced whole on attach, never changed
	reads  [routeReadSources]atomic.Uint64
}

// shardExchanges is one replica's slot. A new replica of the same shard gets a new slot.
type shardExchanges struct {
	view  atomic.Pointer[exchangeView] // nil while the machine restores a snapshot
	floor atomic.Uint64                // highest reply revision + 1; 0 before any reply
}

// exchangeView is a shard's exchanges at one revision. Nothing changes it once it is
// published: the machine replaces a record's slices instead of writing into them, and a
// reader must not write into them either.
type exchangeView struct {
	rev       uint64
	exchanges map[string]clusterExchange
}

// routeReadSource says where a publish read its exchange: the local projection, or a fenced
// read for the named reason.
type routeReadSource uint8

const (
	routeReadLocal     routeReadSource = iota
	routeReadNoReplica                 // this node runs no replica of the exchange's shard
	routeReadUnseeded                  // no reply has set the shard's floor since the replica opened
	routeReadNotFresh                  // the replica is stopped or restoring a snapshot
	routeReadFloor                     // the local copy is older than a reply this node returned
	routeReadMissing                   // the local copy has no such exchange; only a fenced read says so
	routeReadSources
)

// routeReadSourceNames are metric label values. The exchange reply code spelled "missing" is a
// separate vocabulary, so neither names the other's constant.
//
//nolint:goconst // label values, not the exchange reply code of the same spelling
var routeReadSourceNames = [routeReadSources]string{"local", "no_replica", "unseeded", "not_fresh", "floor", "missing"}

func NewExchangeProjection() *ExchangeProjection { return new(ExchangeProjection) }

// Attach makes machine, the state of a new replica of shard, publish to this projection.
func (p *ExchangeProjection) Attach(shard uint64, machine *ClusterMachine) *ClusterMachine {
	machine.projection = p.attach(shard)
	machine.publishExchanges()
	return machine
}

func (p *ExchangeProjection) attach(shard uint64) *shardExchanges {
	slot := new(shardExchanges)
	p.mu.Lock()
	defer p.mu.Unlock()
	next := make(map[uint64]*shardExchanges)
	if current := p.shards.Load(); current != nil {
		maps.Copy(next, *current)
	}
	next[shard] = slot
	p.shards.Store(&next)
	return slot
}

func (p *ExchangeProjection) slot(shard uint64) *shardExchanges {
	if shards := p.shards.Load(); shards != nil {
		return (*shards)[shard]
	}
	return nil
}

// RouteReads reports how many publish-path exchange reads each source answered, by name:
// "local", or the reason a read was fenced.
func (p *ExchangeProjection) RouteReads() map[string]uint64 {
	counts := make(map[string]uint64, routeReadSources)
	for source, name := range routeReadSourceNames {
		counts[name] = p.reads[source].Load()
	}
	return counts
}

// raise lifts the floor to rev. Replies arrive in any order, so it only ever rises.
func (s *shardExchanges) raise(rev uint64) {
	for {
		floor := s.floor.Load()
		if floor > rev || s.floor.CompareAndSwap(floor, rev+1) {
			return
		}
	}
}

// publishExchanges replaces the shard's local view with the machine's exchanges. Apply calls
// it after every change, so the copy costs one map of at most maxClusterExchanges records.
func (m *ClusterMachine) publishExchanges() {
	if m.projection != nil {
		m.projection.view.Store(&exchangeView{rev: m.exchangeRev, exchanges: maps.Clone(m.exchanges)})
	}
}

// exchangeReplicas is the cluster's answer to where an exchange lives.
type exchangeReplicas interface {
	// LocalReplica names the data shard that holds key and reports whether this node hosts a
	// replica of it and whether that replica is running.
	LocalReplica(key string) (shard uint64, hosted, running bool)
}

// useExchangeProjection finds the projection the cluster's shard machines publish to. A
// cluster that names none, or cannot say which replicas it hosts, leaves every publish on the
// fenced read.
func (b *ClusterBroker) useExchangeProjection() {
	views, ok := b.cluster.(interface{ ShardViews() any })
	replicas, hosts := b.cluster.(exchangeReplicas)
	if !ok || !hosts {
		return
	}
	if projection, ok := views.ShardViews().(*ExchangeProjection); ok {
		b.exchangeViews, b.exchangeReplicas = projection, replicas
	}
}

// ExchangeRouteReads is ExchangeProjection.RouteReads for the broker's projection.
func (b *ClusterBroker) ExchangeRouteReads() map[string]uint64 {
	if b.exchangeViews == nil {
		return nil
	}
	return b.exchangeViews.RouteReads()
}

func exchangeShardKey(name string) string { return "\x00exchange:" + name }

// raiseExchangeFloor records that this node returned a reply at rev for name's shard. It runs
// before the reply reaches the client, so no publish that follows an -ok frame routes on an
// older view.
func (b *ClusterBroker) raiseExchangeFloor(name string, rev uint64) {
	if b.exchangeViews == nil {
		return
	}
	shard, _, _ := b.exchangeReplicas.LocalReplica(exchangeShardKey(name))
	if slot := b.exchangeViews.slot(shard); slot != nil {
		slot.raise(rev)
	}
}

// localExchange answers a publish-path describe from the node's projection, or says why it
// cannot. It never reports an exchange missing: the local copy may simply not have it yet.
func (b *ClusterBroker) localExchange(name string) (clusterExchange, routeReadSource) {
	return b.projectedExchange(name, true)
}

// projectedExchange reads name from the node's projection. atFloor holds the read to the
// shard's floor, as a publish needs; without it any applied copy answers.
func (b *ClusterBroker) projectedExchange(name string, atFloor bool) (clusterExchange, routeReadSource) {
	if b.exchangeViews == nil {
		return clusterExchange{}, routeReadNoReplica
	}
	shard, hosted, running := b.exchangeReplicas.LocalReplica(exchangeShardKey(name))
	slot := b.exchangeViews.slot(shard)
	if !hosted || slot == nil {
		return clusterExchange{}, routeReadNoReplica
	}
	view := slot.view.Load()
	if !running || view == nil {
		return clusterExchange{}, routeReadNotFresh
	}
	if atFloor {
		floor := slot.floor.Load()
		if floor == 0 {
			return clusterExchange{}, routeReadUnseeded
		}
		if view.rev < floor-1 {
			return clusterExchange{}, routeReadFloor
		}
	}
	exchange, exists := view.exchanges[name]
	if !exists {
		exchange, exists = knownClusterExchange(name)
	}
	if !exists {
		return clusterExchange{}, routeReadMissing
	}
	return exchange, routeReadLocal
}

// describeForPublish describes the exchange a publish routes through. The node's projection
// answers when it may; otherwise the shard leader does, behind its quorum fence, and that
// reply raises the floor like any other.
func (b *ClusterBroker) describeForPublish(ctx context.Context, name string) (clusterExchangeReply, error) {
	exchange, source := b.localExchange(name)
	if b.exchangeViews != nil {
		b.exchangeViews.reads[source].Add(1)
	}
	if source == routeReadLocal {
		return clusterExchangeReply{Exchange: exchange}, nil
	}
	return b.exchange(ctx, name, clusterExchangeCommand{Kind: exchangeDescribe})
}

// describeForDeadLetter describes an exchange a dead letter routes through. RabbitMQ's
// dead-letter worker routes on its own node's projection at whatever that node has applied,
// and so does this. The floor does not apply: no client on this node waits to see its own
// change in a dead letter's route, and a copy behind the leader routes the way a RabbitMQ node
// that has not applied the change yet would. Only an exchange the copy lacks, or a node
// without a running replica of its shard, takes the fenced read.
//
// That read is never cut off at a fixed time. ctx bounds it and ends only with the worker;
// wait bounds how long this round waits for it. A read the round stops waiting for goes on,
// and a later round takes its answer, so a fence slower than any wait still routes the dead
// letter instead of failing every round. An answer is only as good as its age, though: once
// the local copy answers for the exchange, a parked answer is dropped, and one that finished
// more than clusterDeadLetterReadRetention ago is discarded for a fresh read. Otherwise an
// answer nobody took could route a dead letter on bindings long since changed.
func (b *ClusterBroker) describeForDeadLetter(ctx, wait context.Context, name string) (clusterExchangeReply, error) {
	reads := &b.deadLetterReads
	if exchange, source := b.projectedExchange(name, false); source == routeReadLocal {
		reads.forget(name)
		return clusterExchangeReply{Exchange: exchange}, nil
	}
	reads.mu.Lock()
	read := reads.inFlight[name]
	if read != nil && read.stale(time.Now()) {
		read = nil
	}
	if read == nil {
		read = &deadLetterExchangeRead{done: make(chan struct{})}
		if reads.inFlight == nil {
			reads.inFlight = make(map[string]*deadLetterExchangeRead)
		}
		reads.inFlight[name] = read
		go func() {
			read.reply, read.err = b.exchange(ctx, name, clusterExchangeCommand{Kind: exchangeDescribe})
			read.finished = time.Now()
			close(read.done)
		}()
	}
	reads.mu.Unlock()
	select {
	case <-read.done:
		reads.mu.Lock()
		if reads.inFlight[name] == read {
			delete(reads.inFlight, name)
		}
		reads.mu.Unlock()
		return read.reply, read.err
	case <-wait.Done():
		return clusterExchangeReply{}, wait.Err()
	}
}

// deadLetterExchangeReads are the fenced exchange reads the dead-letter workers have in
// flight, at most one per exchange, which every worker that needs it shares.
type deadLetterExchangeReads struct {
	mu       sync.Mutex
	inFlight map[string]*deadLetterExchangeRead
}

// forget drops the read of name: the local copy answers for it now, and a later round that
// needs the fenced read again must not take an answer from before.
func (r *deadLetterExchangeReads) forget(name string) {
	r.mu.Lock()
	delete(r.inFlight, name)
	r.mu.Unlock()
}

type deadLetterExchangeRead struct {
	done     chan struct{}
	reply    clusterExchangeReply
	err      error
	finished time.Time // set before done closes
}

// stale reports whether the read finished more than clusterDeadLetterReadRetention ago. A
// read still in flight is never stale.
func (r *deadLetterExchangeRead) stale(now time.Time) bool {
	select {
	case <-r.done:
		return now.Sub(r.finished) > clusterDeadLetterReadRetention
	default:
		return false
	}
}
