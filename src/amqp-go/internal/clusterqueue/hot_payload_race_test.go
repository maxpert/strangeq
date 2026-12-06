package clusterqueue

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// nodeCharge sums the shard charges under their mutexes.
func (s *HotPayloadCacheSet) nodeCharge() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, shard := range s.shards {
		shard.mu.Lock()
		total += shard.bytes
		shard.mu.Unlock()
	}
	return total
}

// Two shards admit, copy and settle at once on a full node. The busy shard
// keeps the whole budget; the other settles each body at once, so it stays
// below its floor and takes room from the busy shard's newest entries while
// the busy shard copies and settles. The busy shard fills the node first and
// waits, after its first copy, for the other's first admit, so at least one
// cross-shard eviction always runs. The node counter never exceeds the
// budget, every copy is exact, and once everything settles the node counter
// and every shard's charge are exactly zero. Run with -race: the counter is
// the only state the shards share.
//
//nolint:gocyclo // One test drives both shards and checks every invariant after each step; splitting hides the interleaving it races.
func TestHotPayloadConcurrentShardsKeepOneExactNodeCharge(t *testing.T) {
	const (
		budget = 16 * hotBodyBytes // floor: 2 bodies
		rounds = 300
	)
	caches := testHotPayloadCaches(budget)
	var evictions atomic.Int64
	caches.hook = func(e hotPayloadEvent) {
		if e == hotPayloadEvicting {
			evictions.Add(1)
		}
	}
	shards := []*HotPayloadCache{caches.ForShard(1), caches.ForShard(2)}
	keep := []int{budget / hotBodyBytes, 1}
	admit := func(s int, id MessageID) (messageState, error) {
		body := bytes.Repeat([]byte{byte(id)}, hotBodyBytes)
		source := &hotPayloadSource{Reader: bytes.NewReader(bytes.Clone(body))}
		return (journalBodyOrigin{source: source, hotPayloads: shards[s], state: &machineState{}}).message(id, body)
	}
	lives := make([][]messageState, len(shards))
	for i := range keep[0] {
		m, err := admit(0, MessageID(rounds*len(shards)+i+1))
		require.NoError(t, err)
		require.True(t, isHot(m))
		lives[0] = append(lives[0], m)
	}
	require.EqualValues(t, budget, caches.used.Load(), "the busy shard fills the node")
	firstAdmit := make(chan struct{})
	errs := make(chan error, len(shards))
	var wg sync.WaitGroup
	for s, cache := range shards {
		wg.Go(func() {
			live := lives[s]
			dst := make([]byte, hotBodyBytes)
			for i := range rounds {
				if len(live) > 0 {
					head := live[0]
					want := bytes.Repeat([]byte{byte(head.ID)}, hotBodyBytes)
					if cache.copyBody(head.cold, dst) && !bytes.Equal(dst, want) {
						errs <- fmt.Errorf("shard %d copied wrong bytes for message %d", s+1, head.ID)
						return
					}
					if s == 0 && i == 0 {
						<-firstAdmit
					}
					if len(live) == keep[s] {
						new(machineState).releaseJournalSource(head)
						live = live[1:]
					}
				}
				m, err := admit(s, MessageID(s*rounds+i+1))
				if err != nil {
					errs <- err
					return
				}
				if s == 1 && i == 0 {
					close(firstAdmit)
				}
				if used := caches.used.Load(); used > budget {
					errs <- fmt.Errorf("node charge %d over the budget %d", used, budget)
					return
				}
				live = append(live, m)
			}
			for _, m := range live {
				new(machineState).releaseJournalSource(m)
			}
		})
	}
	wg.Wait()
	caches.hook = nil
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Positive(t, evictions.Load(), "the shard below its floor took room from the busy shard")
	require.Zero(t, caches.used.Load(), "every reserved byte was released exactly once")
	require.Zero(t, caches.nodeCharge())
	for _, cache := range shards {
		require.Nil(t, cache.first)
	}
}

// A shard below its floor that takes room from another shard never unlinks
// an entry while a delivery is copying from it: the copy holds the victim's
// mutex, and the eviction takes it. The hook stops the eviction after it chose
// its victim and before it locks it, starts the copy, and releases the
// eviction from inside the copy.
func TestHotPayloadEvictionWaitsForACopyInProgress(t *testing.T) {
	const budget = 8 * hotBodyBytes // floor: 1 body
	caches := testHotPayloadCaches(budget)
	victim, taker := caches.ForShard(1), caches.ForShard(2)
	var held []messageState
	for i := range budget / hotBodyBytes {
		m, _ := admitHot(t, victim, MessageID(i+1))
		held = append(held, m)
	}
	newest := held[len(held)-1]
	entry := newest.cold.hotPayload
	require.Same(t, victim.last, entry)
	require.EqualValues(t, budget, caches.used.Load())

	chosen, proceed := make(chan struct{}), make(chan struct{})
	var inCopy bool
	caches.hook = func(event hotPayloadEvent) {
		switch event {
		case hotPayloadEvicting:
			close(chosen)
			<-proceed
		case hotPayloadCopying:
			inCopy = true
			require.True(t, entry.linked, "the entry being copied is still linked")
			require.NotNil(t, entry.data)
			close(proceed) // the eviction may run now; it must wait for this copy
		}
	}
	taken := make(chan messageState)
	takenBody := bytes.Repeat([]byte{100}, hotBodyBytes)
	go func() {
		m, _ := (journalBodyOrigin{source: &hotPayloadSource{Reader: bytes.NewReader(bytes.Clone(takenBody))},
			hotPayloads: taker, state: &machineState{}}).message(100, takenBody)
		taken <- m
	}()
	<-chosen
	dst := make([]byte, hotBodyBytes)
	require.True(t, victim.copyBody(newest.cold, dst), "the copy started before the eviction")
	require.True(t, inCopy)
	require.Equal(t, bytes.Repeat([]byte{byte(newest.ID)}, hotBodyBytes), dst, "the copy is exact")
	got := <-taken
	caches.hook = nil

	require.True(t, isHot(got), "the shard below its floor took the room")
	require.False(t, entry.linked, "after the copy, the victim's newest entry was evicted")
	require.Nil(t, entry.data)
	require.Equal(t, budget-hotBodyBytes, victim.bytes)
	require.Equal(t, hotBodyBytes, taker.bytes)
	require.EqualValues(t, budget, caches.used.Load())
	for _, m := range append(held, got) {
		new(machineState).releaseJournalSource(m)
	}
	require.Zero(t, caches.used.Load())
	require.Zero(t, caches.nodeCharge())
}
