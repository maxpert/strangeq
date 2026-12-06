package clusterqueue

import (
	"bytes"
	"testing"
	"time"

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
	caches := testHotPayloadCaches(NodeHotPayloadBytes)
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
	caches := testHotPayloadCaches(NodeHotPayloadBytes)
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
	caches := testHotPayloadCaches(NodeHotPayloadBytes)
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
	caches := testHotPayloadCaches(NodeHotPayloadBytes)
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
	caches := testHotPayloadCaches(budget)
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
	caches := testHotPayloadCaches(budget)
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

// admitUntilHot admits bodies on cache until one is cached, settling each one
// it refused, and returns the cached one with how many were refused. A
// refusing shard reads its clock once per hotClockEvery refusals, so a moved
// clock is seen within that many admits.
func admitUntilHot(t *testing.T, cache *HotPayloadCache, next func() MessageID) (messageState, *hotPayloadSource, int) {
	t.Helper()
	for refused := 0; refused <= hotClockEvery; refused++ {
		m, s := admitHot(t, cache, next())
		if isHot(m) {
			return m, s, refused
		}
		requireDeliversExact(t, m, s, true)
		new(machineState).releaseJournalSource(m)
	}
	t.Fatalf("no body was cached in %d admits", hotClockEvery+1)
	return messageState{}, nil, 0
}

// An idle backlog (a paused consumer, a dead-letter queue) that fills the node
// must not make an active queue on its own shard read every delivery from the
// journal. Within hotIdleAfter of the backlog's publishes its newest bodies are
// refused, as for any queue; once the backlog has sat that long undelivered,
// the shard evicts its own oldest bodies for the active queue's new ones.
func TestHotPayloadIdleBacklogYieldsToAnActiveQueueOnItsShard(t *testing.T) {
	caches := testHotPayloadCaches(NodeHotPayloadBytes)
	clock := time.Unix(1, 0)
	caches.now = func() time.Time { return clock }
	shard := caches.ForShard(1)
	id := MessageID(0)
	next := func() MessageID {
		id++
		return id
	}
	const fits = NodeHotPayloadBytes / hotBodyBytes
	var idle []messageState
	var idleSources []*hotPayloadSource
	for range fits {
		m, s := admitHot(t, shard, next())
		idle, idleSources = append(idle, m), append(idleSources, s)
	}
	require.Equal(t, NodeHotPayloadBytes, shard.bytes, "the idle backlog fills the node")

	m, s := admitHot(t, shard, next())
	require.False(t, isHot(m), "a backlog published just now may be an active queue's head: refuse the newest")
	requireDeliversExact(t, m, s, true)
	new(machineState).releaseJournalSource(m)

	// The backlog has now sat a whole idle period undelivered. The shard sees
	// that at its next clock read, hotClockEvery refusals after its first.
	// From then on the active queue publishes, delivers and acks with a window
	// of 16 bodies, and every delivery is from memory, for as long as it runs.
	clock = clock.Add(hotIdleAfter)
	m, s, refused := admitUntilHot(t, shard, next)
	require.Equal(t, hotClockEvery-1, refused, "the shard reads its clock on every hotClockEvery-th refusal")
	const window = 16
	live, liveSources := []messageState{m}, []*hotPayloadSource{s}
	for round := 1; round < 8*window; round++ {
		m, s := admitHot(t, shard, next())
		require.True(t, isHot(m), "active publish %d is cached", round)
		live, liveSources = append(live, m), append(liveSources, s)
		if round >= window-1 {
			requireDeliversExact(t, live[0], liveSources[0], false)
			new(machineState).releaseJournalSource(live[0])
			live, liveSources = live[1:], liveSources[1:]
		}
	}
	require.Equal(t, NodeHotPayloadBytes-hotBodyBytes, shard.bytes, "the window's last ack left one body of room")
	require.EqualValues(t, shard.bytes, caches.used.Load())

	// The backlog lost exactly the window from its oldest end, and those
	// bodies read back exactly from the journal.
	for i, m := range idle {
		require.Equal(t, i >= window, isHot(m), "idle body %d", i)
	}
	requireDeliversExact(t, idle[0], idleSources[0], true)
	requireDeliversExact(t, idle[window], idleSources[window], false)

	for _, m := range append(idle, live...) {
		new(machineState).releaseJournalSource(m)
	}
	require.Zero(t, shard.bytes)
	require.Zero(t, caches.used.Load())
	require.Nil(t, shard.first)
}

// A loaned body is never evicted, however idle: the shard evicts its oldest
// unloaned idle body instead, and the loaned body keeps its bytes and its
// charge until the loan ends.
func TestHotPayloadIdleEvictionSkipsLoanedBodies(t *testing.T) {
	const budget = 8 * hotBodyBytes
	caches := testHotPayloadCaches(budget)
	clock := time.Unix(1, 0)
	caches.now = func() time.Time { return clock }
	shard := caches.ForShard(1)
	id := MessageID(0)
	next := func() MessageID {
		id++
		return id
	}
	var idle []messageState
	for range budget / hotBodyBytes {
		m, _ := admitHot(t, shard, next())
		idle = append(idle, m)
	}
	loaned := idle[0].cold.hotPayload
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	page := &hotAssignmentPageLease{slots: slots}
	page.left.Store(1)
	lease := &hotAssignmentBodyLease{cache: shard, entry: loaned, page: page}
	shard.mu.Lock()
	loaned.loans++
	shard.mu.Unlock()

	clock = clock.Add(hotIdleAfter)
	m, _ := admitHot(t, shard, next())
	require.False(t, isHot(m), "the first refusal after a quiet node starts the idle clock")
	new(machineState).releaseJournalSource(m)
	clock = clock.Add(hotIdleAfter)
	m, _, _ = admitUntilHot(t, shard, next)
	require.True(t, isHot(idle[0]), "the loaned oldest body stays")
	require.False(t, isHot(idle[1]), "the oldest unloaned idle body is evicted")
	require.True(t, isHot(idle[2]))
	require.Equal(t, budget, shard.bytes)

	for _, m := range append(idle, m) {
		new(machineState).releaseJournalSource(m)
	}
	require.Equal(t, hotBodyBytes, shard.bytes, "the loan keeps its charge after its body is settled")
	lease.Release()
	require.Zero(t, shard.bytes)
	require.Zero(t, caches.used.Load())
}

// A shard whose idle bodies hold less than a new body needs evicts none of
// them: they would be dropped and the body refused anyway. With enough idle
// bytes it evicts only as many as the new body needs, oldest first.
func TestHotPayloadIdleEvictionOnlyWhenItMakesRoom(t *testing.T) {
	const budget = 8 * hotBodyBytes
	caches := testHotPayloadCaches(budget)
	clock := time.Unix(1, 0)
	caches.now = func() time.Time { return clock }
	shard := caches.ForShard(1)
	id := MessageID(0)
	next := func() MessageID {
		id++
		return id
	}
	var held []messageState
	for range budget / hotBodyBytes {
		m, _ := admitHot(t, shard, next())
		held = append(held, m)
	}
	// The first refusal opens an idle epoch. Six bodies settle and six new ones
	// are linked in it, so only the two oldest can become idle.
	m, _ := admitHot(t, shard, next())
	require.False(t, isHot(m))
	new(machineState).releaseJournalSource(m)
	for _, m := range held[2:] {
		new(machineState).releaseJournalSource(m)
	}
	held = held[:2]
	for range 6 {
		m, _ := admitHot(t, shard, next())
		require.True(t, isHot(m))
		held = append(held, m)
	}

	// The clock moves; the refusal that reads it is the hotClockEvery-th.
	clock = clock.Add(hotIdleAfter)
	for range hotClockEvery - 1 {
		m, _ := admitHot(t, shard, next())
		require.False(t, isHot(m), "no clock read yet, so nothing is idle")
		new(machineState).releaseJournalSource(m)
	}
	large := bytes.Repeat([]byte{0x5a}, 3*hotBodyBytes)
	origin := journalBodyOrigin{source: &hotPayloadSource{Reader: bytes.NewReader(bytes.Clone(large))},
		hotPayloads: shard, state: &machineState{}}
	big, err := origin.message(next(), large)
	require.NoError(t, err)
	require.Nil(t, big.cold.hotPayload, "two idle bodies cannot make room for three")
	require.True(t, isHot(held[0]), "so neither is evicted")
	require.True(t, isHot(held[1]))
	new(machineState).releaseJournalSource(big)

	m, _ = admitHot(t, shard, next())
	require.True(t, isHot(m), "one idle body makes room for one")
	require.False(t, isHot(held[0]), "the oldest is evicted")
	require.True(t, isHot(held[1]), "and only the oldest")
	require.Equal(t, budget, shard.bytes)

	for _, m := range append(held, m) {
		new(machineState).releaseJournalSource(m)
	}
	require.Zero(t, shard.bytes)
	require.Zero(t, caches.used.Load())
}
