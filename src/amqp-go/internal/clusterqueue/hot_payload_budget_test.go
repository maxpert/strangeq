package clusterqueue

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// hotBodyBytes is the body size of these tests. The owned-copy path charges
// exactly the body's length, so every charge below is a whole number of bodies.
const hotBodyBytes = 64 << 10

// admitHot builds one 64 KiB message on cache through the owned-copy path and
// returns it with the source its cold reads would count on.
func admitHot(t *testing.T, cache *HotPayloadCache, id MessageID) (messageState, *hotPayloadSource) {
	t.Helper()
	body := bytes.Repeat([]byte{byte(id)}, hotBodyBytes)
	source := &hotPayloadSource{Reader: bytes.NewReader(bytes.Clone(body))}
	message, err := (journalBodyOrigin{source: source, hotPayloads: cache, state: &machineState{}}).message(id, body)
	require.NoError(t, err)
	return message, source
}

// isHot reports whether a delivery of m would be copied from the cache.
func isHot(m messageState) bool {
	e := m.cold.hotPayload
	return e != nil && e.linked && e.data != nil
}

// requireDeliversExact appends m's body and checks it byte for byte, and
// whether the journal source was read for it.
func requireDeliversExact(t *testing.T, m messageState, source *hotPayloadSource, cold bool) {
	t.Helper()
	before := source.reads.Load()
	got, err := m.delivery(1).appendBody(make([]byte, 0, hotBodyBytes), nil)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{byte(m.ID)}, hotBodyBytes), got)
	require.Equal(t, cold, source.reads.Load() != before, "message %d read from the journal", m.ID)
}

// One busy queue may use the whole node budget, as a RabbitMQ quorum queue may
// fill the node's shared Ra mem table. When the node is full, the NEWEST body
// stays journal-backed: for a FIFO queue the oldest is the next delivery, so
// evicting it would make every delivery cold.
func TestHotPayloadOneShardUsesTheWholeNodeBudgetAndRefusesTheNewest(t *testing.T) {
	caches := NewShardedHotPayloadCache(NodeHotPayloadBytes)
	cache := caches.ForShard(1)
	const fits = NodeHotPayloadBytes / hotBodyBytes
	messages := make([]messageState, 0, fits+1)
	sources := make([]*hotPayloadSource, 0, fits+1)
	for i := range fits + 1 {
		m, source := admitHot(t, cache, MessageID(i+1))
		messages, sources = append(messages, m), append(sources, source)
	}
	require.Equal(t, NodeHotPayloadBytes, cache.bytes, "one shard holds the whole 64 MiB node budget")
	require.EqualValues(t, NodeHotPayloadBytes, caches.used.Load(), "the node counter is the shard's charge")
	live, count := 0, 0
	for entry := cache.first; entry != nil; entry = entry.next {
		live += entry.charge
		count++
	}
	require.Equal(t, cache.bytes, live, "charge includes every reachable owned payload")
	require.Equal(t, fits, count)
	require.True(t, isHot(messages[0]), "the head of the queue, the next delivery, stays in memory")
	require.True(t, isHot(messages[fits-1]))
	require.Nil(t, messages[fits].cold.hotPayload, "the newest body over the budget stays journal-backed")
	requireDeliversExact(t, messages[0], sources[0], false)
	requireDeliversExact(t, messages[fits], sources[fits], true)

	// Delivering and settling the head frees room for the next publish.
	new(machineState).releaseJournalSource(messages[0])
	next, source := admitHot(t, cache, MessageID(fits+2))
	require.True(t, isHot(next))
	requireDeliversExact(t, next, source, false)
	for _, m := range append(messages[1:], next) {
		new(machineState).releaseJournalSource(m)
	}
	require.Zero(t, cache.bytes)
	require.Zero(t, caches.used.Load())
	require.Nil(t, cache.first)
	require.Nil(t, cache.last)

	oversize := make([]byte, NodeHotPayloadBytes+1)
	origin := journalBodyOrigin{source: &hotPayloadSource{Reader: bytes.NewReader(oversize)},
		hotPayloads: cache, state: &machineState{}}
	message, err := origin.message(1, oversize)
	require.NoError(t, err)
	require.Nil(t, message.cold.hotPayload, "a body over the whole budget is never admitted")
	require.Zero(t, caches.used.Load())
}

// Two queues with no consumer must not starve a third. Every shard is
// guaranteed a floor of budget/8: a shard below it takes the room from the
// newest entries of the largest shard, which for a FIFO queue are the bodies
// farthest from delivery.
func TestHotPayloadIdleBacklogsCannotStarveAnActiveQueue(t *testing.T) {
	caches := NewShardedHotPayloadCache(NodeHotPayloadBytes)
	idleA, idleB, active := caches.ForShard(1), caches.ForShard(2), caches.ForShard(9)
	const (
		budget = NodeHotPayloadBytes
		floor  = budget / 8
	)
	id := MessageID(0)
	admit := func(cache *HotPayloadCache) (messageState, *hotPayloadSource) {
		id++
		return admitHot(t, cache, id)
	}
	var a []messageState
	var aSources []*hotPayloadSource
	for range budget/hotBodyBytes + 4 {
		m, s := admit(idleA)
		a, aSources = append(a, m), append(aSources, s)
	}
	require.Equal(t, budget, idleA.bytes, "an idle backlog may fill an empty node")
	var b []messageState
	for range budget / hotBodyBytes {
		m, _ := admit(idleB)
		b = append(b, m)
	}
	require.Equal(t, floor, idleB.bytes, "the second idle backlog takes exactly its floor, then refuses its newest")
	require.Equal(t, budget-floor, idleA.bytes, "it took the room from the newest entries of the largest shard")
	require.True(t, isHot(b[floor/hotBodyBytes-1]))
	require.Nil(t, b[floor/hotBodyBytes].cold.hotPayload)

	// The active queue publishes, delivers and acks; its window never exceeds
	// its floor, so every delivery is from memory, for as long as it runs.
	const window = floor / hotBodyBytes
	var live []messageState
	var liveSources []*hotPayloadSource
	for round := range 4 * window {
		m, s := admit(active)
		live, liveSources = append(live, m), append(liveSources, s)
		if round >= window-1 {
			requireDeliversExact(t, live[0], liveSources[0], false)
			new(machineState).releaseJournalSource(live[0])
			live, liveSources = live[1:], liveSources[1:]
		}
	}
	require.Equal(t, floor-hotBodyBytes, active.bytes)
	require.Equal(t, budget-2*floor, idleA.bytes, "the active queue took its floor from the largest shard only")
	require.Equal(t, floor, idleB.bytes)

	// The idle head stays hot; its evicted newest body is read back exactly.
	require.True(t, isHot(a[0]))
	requireDeliversExact(t, a[0], aSources[0], false)
	last := len(a) - 5
	require.False(t, isHot(a[last]), "the largest shard lost its newest entries")
	requireDeliversExact(t, a[last], aSources[last], true)

	for _, m := range a {
		new(machineState).releaseJournalSource(m)
	}
	for _, m := range append(b, live...) {
		new(machineState).releaseJournalSource(m)
	}
	for _, cache := range []*HotPayloadCache{idleA, idleB, active} {
		require.Zero(t, cache.bytes)
		require.Nil(t, cache.first)
	}
	require.Zero(t, caches.used.Load())
}

// Of two shards holding equal bytes above their floors, the lower shard id
// loses its newest entry, whatever order the node keeps its shards in.
func TestHotPayloadEqualVictimsLoseByLowerShardID(t *testing.T) {
	caches := NewShardedHotPayloadCache(NodeHotPayloadBytes)
	high, low, taker := caches.ForShard(7), caches.ForShard(3), caches.ForShard(5)
	var held []messageState
	for _, cache := range []*HotPayloadCache{high, low} {
		for i := range NodeHotPayloadBytes / 2 / hotBodyBytes {
			m, _ := admitHot(t, cache, MessageID(i+1))
			held = append(held, m)
		}
	}
	require.Equal(t, high.bytes, low.bytes)
	m, _ := admitHot(t, taker, 1)
	require.True(t, isHot(m))
	require.Equal(t, NodeHotPayloadBytes/2-hotBodyBytes, low.bytes, "the lower shard id is the victim")
	require.Equal(t, NodeHotPayloadBytes/2, high.bytes)
	for _, m := range append(held, m) {
		new(machineState).releaseJournalSource(m)
	}
	require.Zero(t, caches.used.Load())
}

// A shard below its floor takes room from the shard holding the most bytes
// above its floor, not from any shard above its floor.
func TestHotPayloadVictimIsTheLargestShard(t *testing.T) {
	caches := NewShardedHotPayloadCache(NodeHotPayloadBytes)
	small, large, taker := caches.ForShard(2), caches.ForShard(7), caches.ForShard(9)
	var held []messageState
	for i := range NodeHotPayloadBytes / 4 / hotBodyBytes {
		m, _ := admitHot(t, small, MessageID(i+1))
		held = append(held, m)
	}
	for i := range NodeHotPayloadBytes * 3 / 4 / hotBodyBytes {
		m, _ := admitHot(t, large, MessageID(i+1))
		held = append(held, m)
	}
	m, _ := admitHot(t, taker, 1)
	require.True(t, isHot(m))
	require.Equal(t, NodeHotPayloadBytes/4, small.bytes, "the smaller shard above its floor keeps its bodies")
	require.Equal(t, NodeHotPayloadBytes*3/4-hotBodyBytes, large.bytes, "the largest shard is the victim")
	for _, m := range append(held, m) {
		new(machineState).releaseJournalSource(m)
	}
	require.Zero(t, caches.used.Load())
}

// The victim settles down to its floor between the choice and the eviction.
// Under its own lock the victim is no longer above its floor, so it keeps its
// last body; its settles made room, so the taker admits its body hot instead
// of refusing it.
func TestHotPayloadVictimAtItsFloorAfterTheChoiceKeepsItsLastBody(t *testing.T) {
	const budget = 8 * hotBodyBytes // floor: 1 body
	caches := NewShardedHotPayloadCache(budget)
	victim, taker := caches.ForShard(1), caches.ForShard(2)
	var held []messageState
	for i := range budget / hotBodyBytes {
		m, _ := admitHot(t, victim, MessageID(i+1))
		held = append(held, m)
	}
	var chosen int
	caches.hook = func(e hotPayloadEvent) {
		if e == hotPayloadEvicting {
			chosen++
			for _, m := range held[1:] {
				new(machineState).releaseJournalSource(m)
			}
			held = held[:1]
		}
	}
	m, _ := admitHot(t, taker, 100)
	caches.hook = nil
	require.Equal(t, 1, chosen)
	require.True(t, isHot(held[0]), "a victim at its floor keeps its last body")
	require.Equal(t, hotBodyBytes, victim.bytes)
	require.True(t, isHot(m), "the victim's settles made room, so the taker is hot")
	require.Equal(t, hotBodyBytes, taker.bytes)
	for _, m := range append(held, m) {
		new(machineState).releaseJournalSource(m)
	}
	require.Zero(t, caches.used.Load())
}

// A taker whose every victim changes before it is locked (it settles all its
// bodies while another shard refills the node) spends a bounded number of
// eviction rounds, then refuses the body instead of looping.
func TestHotPayloadReserveGivesUpAfterItsEvictionRounds(t *testing.T) {
	const budget = 8 * hotBodyBytes // floor: 1 body
	caches := NewShardedHotPayloadCache(budget)
	taker := caches.ForShard(1)
	var held []messageState
	for i := range budget / hotBodyBytes {
		m, _ := admitHot(t, caches.ForShard(2), MessageID(i+1))
		held = append(held, m)
	}
	rounds := hotReserveRounds(hotBodyBytes)
	var chosen int
	caches.hook = func(e hotPayloadEvent) {
		if e != hotPayloadEvicting {
			return
		}
		chosen++
		if chosen > rounds {
			return // past the bound: stop refilling, so an unbounded loop ends
		}
		for _, m := range held {
			new(machineState).releaseJournalSource(m)
		}
		held = held[:0]
		refill := caches.ForShard(uint64(chosen + 2))
		for i := range budget / hotBodyBytes {
			m, _ := admitHot(t, refill, MessageID(i+1))
			held = append(held, m)
		}
	}
	m, _ := admitHot(t, taker, 100)
	caches.hook = nil
	require.Equal(t, rounds, chosen, "reserve stops after hotReserveRounds eviction rounds")
	require.False(t, isHot(m), "a node that stays full refuses the body")
	require.Zero(t, taker.bytes)
	for _, m := range append(held, m) {
		new(machineState).releaseJournalSource(m)
	}
	require.Zero(t, caches.used.Load())
}
