package clusterqueue

import (
	"sync"
	"sync/atomic"
	"time"
)

// NodeHotPayloadBytes is a node's hot payload budget, shared by all of its
// shards. A RabbitMQ quorum queue delivers from its node's Ra mem tables, which
// every queue on the node shares (up to the 512 MiB WAL); 64 MiB holds the
// measured backlogs (1p1c: ~12.5 MiB, 4p4c: ~26 MiB of unacked bodies).
const NodeHotPayloadBytes = 64 << 20

// HotPayloadCacheSet is one node's hot payload budget. Every shard has its own
// cache, with its own list and mutex, and every cache charges the one node
// counter, so a single busy queue may use the whole budget.
//
// When the node is full, a shard at or above its floor (budget/8) refuses its
// newest entry: for a FIFO queue the oldest is the next delivery, so evicting
// it would make every delivery cold. The exception is an idle oldest entry,
// one that has sat undelivered for at least hotIdleAfter: that is a backlog no
// consumer is taking (a paused consumer, a dead-letter queue), so the shard
// evicts it for the new entry, and an idle backlog cannot starve an active
// queue on its own shard. A shard below its floor takes room from the newest
// unloaned entry of the largest shard above its floor, so backlogs on other
// shards cannot keep it from its floor. This bounds live cache ownership, not
// total process RSS or Raft's own owners.
type HotPayloadCacheSet struct {
	budget, floor int
	used          atomic.Int64 // reserved in reserve, released only in freeLocked
	pageSlots     chan struct{}
	mu            sync.Mutex // guards shards
	shards        map[uint64]*HotPayloadCache
	// hook is nil outside tests. It runs at the named points of a copy and of
	// a cross-shard eviction, so a test can order the two. At
	// hotPayloadCopying it runs under the copying shard's mutex, so it must
	// not take a cache lock (a shard's mutex or mu) there.
	hook func(hotPayloadEvent)
	// now is time.Now unless a test pins it. Only every hotClockEvery-th
	// refusing reserve of a shard reads it.
	now func() time.Time
}

type hotPayloadEvent uint8

const (
	// hotPayloadCopying: copyBody holds the cache mutex and is about to copy.
	hotPayloadCopying hotPayloadEvent = iota + 1
	// hotPayloadEvicting: a shard below its floor chose its victim shard and
	// is about to take the victim's mutex. It holds no cache lock.
	hotPayloadEvicting
)

// NewShardedHotPayloadCache is a node's hot payload caches, sharing budget
// bytes. A broker passes NodeHotPayloadBytes.
func NewShardedHotPayloadCache(budget int) *HotPayloadCacheSet {
	return &HotPayloadCacheSet{budget: budget, floor: budget / 8, now: time.Now,
		pageSlots: make(chan struct{}, maxHotAssignmentPages), shards: make(map[uint64]*HotPayloadCache)}
}

// PinClock makes the set's clock read at from now on, so no shard starts an
// idle epoch after its first and nothing becomes idle. It is for tests whose
// refusals must not depend on how long they run; call it before any admit.
func (s *HotPayloadCacheSet) PinClock(at time.Time) {
	s.now = func() time.Time { return at }
}

// ForShard returns shard id's cache: the same cache on every call, so a
// machine rebuilt for the shard keeps charging what its predecessor admitted.
func (s *HotPayloadCacheSet) ForShard(id uint64) *HotPayloadCache {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.shards[id]
	if c == nil {
		c = &HotPayloadCache{node: s, id: id}
		s.shards[id] = c
	}
	return c
}

// A hotPayloadEntry owns exactly one backing command allocation (or a private
// body copy for callers without provenance). A batch shares one entry and one
// charge. Eviction detaches lookup immediately; explicit body loans keep the
// data and its full charge until the last loan releases. Portable captures do
// not own slices. Every field is protected by its shard cache's mutex.
type hotPayloadEntry struct {
	data       []byte
	charge     int
	bodies     int
	loans      int
	epoch      uint32 // its shard's idle epoch when it was linked
	linked     bool
	prev, next *hotPayloadEntry
}

// hotCommand is borrowed only during apply. It is never retained by a journal
// body or its source. Once attempted, data is cleared and only the cache entry
// can retain that backing array beyond apply.
type hotCommand struct {
	data      []byte
	charge    int
	entry     *hotPayloadEntry
	attempted bool
}

func immutableHotCommand(data []byte, source any) *hotCommand {
	owned, ok := source.(interface{ ImmutableJournalCommandBacking() (prefix, capacity int) })
	if !ok {
		return nil
	}
	prefix, capacity := owned.ImmutableJournalCommandBacking()
	if prefix <= 0 || capacity <= prefix || cap(data) != capacity-prefix {
		return nil
	}
	return &hotCommand{data: data, charge: capacity}
}

// HotPayloadCache is one shard's immutable payloads, charged to its node's
// budget. Copying into replies while holding mu keeps captures from pinning
// uncharged cache arrays. Snapshots always read and check the original
// physical journal source. Only the shard's apply goroutine admits.
type HotPayloadCache struct {
	node        *HotPayloadCacheSet
	id          uint64 // the shard's id: of two equal victims, the lower id is evicted from
	mu          sync.Mutex
	bytes       int // this shard's share of node.used
	first, last *hotPayloadEntry
	// epoch counts idle periods: a refusing reserve starts the next one once
	// hotIdleAfter has passed since epochStart, so every entry linked two or
	// more epochs ago has sat undelivered for at least hotIdleAfter. The
	// per-message path only copies epoch into the entry it links. refusals
	// counts refusing reserves, which read the clock once per hotClockEvery.
	epoch      uint32
	refusals   uint32
	epochStart time.Time
}

// admit caches borrowed, the body's bytes at offset at of its command.
func (c *HotPayloadCache) admit(body *journalBody, at int64, borrowed []byte, command *hotCommand) {
	if c == nil {
		return
	}
	if command != nil {
		if !command.attempted {
			command.attempted = true
			// command belongs to this apply; checking its span reads no cache state.
			if hotCommandSpan(command.data, at, borrowed) && c.reserve(command.charge) {
				c.mu.Lock()
				command.entry = c.linkLocked(command.data, command.charge)
				c.mu.Unlock()
			}
			command.data = nil
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		entry := command.entry
		// Another shard may have evicted the entry since it was linked.
		if entry == nil || !hotCommandSpan(entry.data, at, borrowed) {
			return
		}
		body.hotPayload, body.hotStart = entry, int(at)
		entry.bodies++
		return
	}
	// Uncertified readers keep the safe existing copy path. Reserve before
	// allocation; borrowed input may be reused as soon as apply returns.
	if !c.reserve(len(borrowed)) {
		return
	}
	data := make([]byte, len(borrowed))
	copy(data, borrowed)
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.linkLocked(data, len(data))
	entry.bodies = 1
	body.hotPayload = entry
}

// The CRC was computed over borrowed, so the certificate can authorize only
// that exact in-place subspan, not unrelated bytes with the same length.
func hotCommandSpan(command []byte, offset int64, borrowed []byte) bool {
	if len(borrowed) == 0 || offset < 0 || offset >= int64(len(command)) ||
		len(borrowed) > len(command)-int(offset) {
		return false
	}
	return &command[int(offset)] == &borrowed[0]
}

// hotReserveRetries is how many eviction rounds one reserve may spend beyond
// the ones its charge needs, for victims that changed between the choice and
// the eviction, or for room another shard took first.
const hotReserveRetries = 8

// hotReserveRounds bounds the eviction rounds of one reserve. Every entry
// holds at least minJournalBodyBytes (smaller bodies stay inline), so a round
// that evicts frees at least that much.
func hotReserveRounds(charge int) int {
	return charge/minJournalBodyBytes + hotReserveRetries
}

// reserve charges charge bytes to the node for c, or reports false and the
// entry stays journal-backed. The caller holds no cache mutex.
func (c *HotPayloadCache) reserve(charge int) bool {
	s := c.node
	if charge > s.budget {
		return false
	}
	for rounds := hotReserveRounds(charge); ; {
		used := s.used.Load()
		if used+int64(charge) <= int64(s.budget) {
			if s.used.CompareAndSwap(used, used+int64(charge)) {
				return true
			}
			continue
		}
		// The node is full. At or above its floor a shard evicts its own idle
		// oldest entries, or else refuses its own newest entry; below it, it
		// takes room from the largest shard.
		c.mu.Lock()
		below := c.bytes+charge <= s.floor
		freed := false
		if !below && rounds > 0 {
			if c.refusals%hotClockEvery == 0 {
				c.tickLocked()
			}
			c.refusals++
			// The list is in link order: if the oldest entry is not idle, none is.
			if c.first != nil && c.first.epoch+2 <= c.epoch {
				freed = c.evictIdleLocked(int(used) + charge - s.budget)
			}
		}
		c.mu.Unlock()
		if freed {
			rounds--
			continue
		}
		if !below || rounds == 0 || !s.evictNewestOfLargest(c) {
			return false
		}
		rounds--
	}
}

// hotIdleAfter is how long a cached body sits undelivered before its shard,
// when full, evicts it for a new body. A queue that delivers from the head of
// a full 64 MiB cache within it is taking at least 32 MiB/s; a slower queue
// may lose its cached head, and its deliveries then read from the journal at a
// rate the disk sustains. A delivered body awaiting its ack ages the same way:
// only a requeue would read it again.
const hotIdleAfter = 2 * time.Second

// hotClockEvery is how many refusing reserves a shard makes per clock read. A
// clock read costs several times the rest of a refusal; once per 128 it adds
// a fraction of a nanosecond to each. The price is that an idle epoch starts
// up to 128 refusals late, which matters only to a shard refusing rarely.
const hotClockEvery = 128

// tickLocked reads the clock and starts the next idle epoch if hotIdleAfter
// has passed since this one began. A refusing reserve calls it once per
// hotClockEvery refusals, starting with the first. An epoch starts only when a
// clock read shows hotIdleAfter has passed, so reading less often only makes
// epochs longer: an entry linked two or more epochs ago has still sat in
// memory for at least hotIdleAfter. Only a refusing reserve calls it, so a
// shard's epochs advance only while the node is full and the shard refuses.
func (c *HotPayloadCache) tickLocked() {
	if now := c.node.now(); now.Sub(c.epochStart) >= hotIdleAfter {
		c.epoch++
		c.epochStart = now
	}
}

// evictIdleLocked unlinks c's oldest unloaned idle entries until it has freed
// need bytes, and reports whether it did. When its idle entries hold less than
// need it evicts nothing: they would be dropped and the body refused anyway.
// A loaned entry is skipped: unlinking it would free nothing until its loans
// end. The list is in link order, so the first entry that is not idle ends
// the idle prefix.
func (c *HotPayloadCache) evictIdleLocked(need int) bool {
	idle := 0
	for entry := c.first; entry != nil && idle < need && entry.epoch+2 <= c.epoch; entry = entry.next {
		if entry.loans == 0 {
			idle += entry.charge
		}
	}
	if idle < need {
		return false
	}
	for entry, freed := c.first, 0; freed < need; {
		next := entry.next
		if entry.loans == 0 {
			freed += entry.charge
			c.removeLocked(entry)
		}
		entry = next
	}
	return true
}

// evictNewestOfLargest unlinks the newest unloaned entry of the shard, other
// than c, that holds the most bytes above its floor (the lowest shard id of
// equals). It reports false only when no shard is a victim. When the victim
// changed between the choice and its lock (it settled down to its floor, or
// its entries were loaned), it unlinks nothing and reports true, so reserve
// tries the node counter again: the victim's settles may have made room.
//
// It holds at most one cache mutex at a time, so two shards evicting from
// each other cannot deadlock, and a copy in progress on the victim finishes
// before the victim's entry is unlinked.
func (s *HotPayloadCacheSet) evictNewestOfLargest(c *HotPayloadCache) bool {
	var victim *HotPayloadCache
	most := s.floor
	s.mu.Lock()
	for _, shard := range s.shards {
		if shard == c {
			continue
		}
		shard.mu.Lock()
		larger := shard.bytes > most || shard.bytes == most && victim != nil && shard.id < victim.id
		if larger && shard.newestUnloanedLocked() != nil {
			victim, most = shard, shard.bytes
		}
		shard.mu.Unlock()
	}
	s.mu.Unlock()
	if victim == nil {
		return false
	}
	if s.hook != nil {
		s.hook(hotPayloadEvicting)
	}
	victim.mu.Lock()
	defer victim.mu.Unlock()
	entry := victim.newestUnloanedLocked()
	if victim.bytes > s.floor && entry != nil {
		victim.removeLocked(entry)
	}
	return true
}

// newestUnloanedLocked is the newest linked entry no writer has borrowed from:
// unlinking a loaned entry would free nothing until its loans end.
func (c *HotPayloadCache) newestUnloanedLocked() *hotPayloadEntry {
	for entry := c.last; entry != nil; entry = entry.prev {
		if entry.loans == 0 {
			return entry
		}
	}
	return nil
}

// linkLocked appends a new entry for data, whose charge reserve has already
// taken from the node.
func (c *HotPayloadCache) linkLocked(data []byte, charge int) *hotPayloadEntry {
	c.bytes += charge
	entry := &hotPayloadEntry{data: data, charge: charge, epoch: c.epoch, linked: true, prev: c.last}
	if c.last == nil {
		c.first = entry
	} else {
		c.last.next = entry
	}
	c.last = entry
	return entry
}

func (c *HotPayloadCache) copyBody(body *journalBody, dst []byte) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := body.hotPayload
	if entry == nil || !entry.linked || entry.data == nil {
		return false
	}
	if hook := c.node.hook; hook != nil {
		hook(hotPayloadCopying)
	}
	if sp := body.splice; sp != nil {
		n := copy(dst, sp.prefix)
		copy(dst[n:], entry.data[body.hotStart+sp.rawSkip:body.hotStart+sp.rawSize])
		return true
	}
	copy(dst, entry.data[body.hotStart:body.hotStart+body.size])
	return true
}

// share makes to a second owner of from's hot entry. It is nil-safe and does
// nothing when from has no entry. Only the apply goroutine calls it.
func (c *HotPayloadCache) share(from, to *journalBody) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry := from.hotPayload; entry != nil {
		to.hotPayload, to.hotStart = entry, from.hotStart
		entry.bodies++
	}
}

func (c *HotPayloadCache) remove(body *journalBody) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := body.hotPayload
	if entry == nil {
		return
	}
	body.hotPayload = nil
	entry.bodies--
	if entry.bodies == 0 {
		c.removeLocked(entry)
	}
}

func (c *HotPayloadCache) removeLocked(entry *hotPayloadEntry) {
	if entry.linked {
		if entry.prev == nil {
			c.first = entry.next
		} else {
			entry.prev.next = entry.next
		}
		if entry.next == nil {
			c.last = entry.prev
		} else {
			entry.next.prev = entry.prev
		}
		entry.prev, entry.next = nil, nil
		entry.linked = false
	}
	if entry.loans == 0 {
		c.freeLocked(entry)
	}
}

// freeLocked is the only place a charge leaves the shard and the node.
func (c *HotPayloadCache) freeLocked(entry *hotPayloadEntry) {
	if entry.data != nil {
		entry.data = nil
		c.bytes -= entry.charge
		c.node.used.Add(-int64(entry.charge))
	}
}

// ChargedBytes is the node's charge against its budget, including entries
// that are unlinked but still pinned by loans. It is nil-safe.
func (s *HotPayloadCacheSet) ChargedBytes() uint64 {
	if s == nil {
		return 0
	}
	return uint64(s.used.Load()) //nolint:gosec // never negative: freeLocked subtracts only what reserve added
}
