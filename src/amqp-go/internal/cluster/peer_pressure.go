package cluster

import (
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
)

const (
	pressureStatusBytes = 10
	pressureFlagPressed = 1 << 0
	pressureFlagQuota   = 1 << 1
	// pressureFresh is how long a peer's status counts. A silent peer stops
	// blocking publishes after this.
	pressureFresh    = 2 * time.Second
	pressureInterval = 250 * time.Millisecond
)

// peerStatus is the last pressure status a peer sent. base is the node's
// debit total to that peer when the answered batch was sent.
type peerStatus struct {
	pressured bool
	room      int64
	k         int64
	base      int64
	at        time.Time
}

type peerPressureState struct {
	table *peerPressureTable
	// debited is the monotonic total of bounded bytes this node admitted into
	// groups the peer is a voter of.
	debited atomic.Int64
	mu      sync.Mutex
	status  peerStatus
	// excluded is set once the peer reports a room at or below its refusal
	// line, and cleared once it reports a room of zero or more.
	excluded bool
}

// peerPressureTable holds what peers last said about their journal quota.
// The zero value is ready to use.
type peerPressureTable struct {
	// pressuredPeers is recomputed by refresh, never maintained incrementally,
	// so a peer that goes silent cannot keep the fast path off forever.
	pressuredPeers atomic.Int32
	// leaders is the number of distinct leader nodes of the groups this node
	// hosts, reported to peers as k. Refreshed by the same ticker.
	leaders atomic.Int32
	// voters is the number of distinct voters of the groups this node hosts.
	// Refreshed by the same ticker.
	voters atomic.Int32
	// refusalRoom is the reported room at or below which a peer is past its
	// free line and drops every append, taken from this node's quota since the nodes
	// of a cluster share the quota setting. Zero means the line for the
	// smallest reserve.
	refusalRoom atomic.Int64
	admitMu     sync.Mutex // makes check-and-debit across peers atomic
	mu          sync.RWMutex
	peers       map[uint64]*peerPressureState
}

func (t *peerPressureTable) peer(id uint64) *peerPressureState {
	t.mu.RLock()
	p := t.peers[id]
	t.mu.RUnlock()
	if p != nil {
		return p
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if p = t.peers[id]; p == nil {
		if t.peers == nil {
			t.peers = make(map[uint64]*peerPressureState)
		}
		p = &peerPressureState{table: t}
		t.peers[id] = p
	}
	return p
}

// encodePressureStatus builds the 10-byte status: flags, i64 room, u8 k.
func encodePressureStatus(pressured, hasQuota bool, room int64, k int) []byte {
	b := make([]byte, pressureStatusBytes)
	if pressured {
		b[0] |= pressureFlagPressed
	}
	if hasQuota {
		b[0] |= pressureFlagQuota
	}
	binary.BigEndian.PutUint64(b[1:], uint64(room))
	b[9] = byte(min(max(k, 1), math.MaxUint8))
	return b
}

// decodePressureStatus reads a status. Anything but exactly 10 bytes with a
// nonzero k is ignored, so a peer without a beacon changes nothing.
func decodePressureStatus(b []byte) (peerStatus, bool) {
	if len(b) != pressureStatusBytes || b[9] == 0 {
		return peerStatus{}, false
	}
	return peerStatus{
		pressured: b[0]&pressureFlagPressed != 0 && b[0]&pressureFlagQuota != 0,
		room:      int64(binary.BigEndian.Uint64(b[1:])),
		k:         int64(b[9]),
	}, true
}

func (t *peerPressureTable) refusalLine() int64 {
	if line := t.refusalRoom.Load(); line != 0 {
		return line
	}
	return clusterraft.PeerRefusalRoom(0)
}

// record stores a decoded status that answered a batch sent when the debit
// total was base. Several lanes report to one peer, so an older batch's
// answer never replaces a newer one's. A fresh pressured status raises
// pressuredPeers from 0 to 1 at once, so the fast path doesn't wait up to a
// tick to see it. Whether the peer counts for a group is still decided by that
// group's voters. The tick owns the count from there.
//
// A peer whose room is at or below the refusal line is past its free line and
// drops every append that carries entries, so its room no longer limits
// anything sent to it: it is excluded from admission and catches up by
// snapshot. It counts again once its room is back to zero or more, an eighth
// of the reserve below the line, so usage moving with each apply can't flip it
// on every status.
func (p *peerPressureState) record(s peerStatus, base int64, now time.Time) {
	s.base, s.at = base, now
	p.mu.Lock()
	stored := s.base >= p.status.base
	if stored {
		p.status = s
		switch {
		case s.pressured && s.room <= p.table.refusalLine():
			p.excluded = true
		case s.room >= 0:
			p.excluded = false
		}
	}
	excluded := p.excluded
	p.mu.Unlock()
	if stored && s.pressured && !excluded && p.table.pressuredPeers.Load() == 0 {
		// refresh holds the write lock from counting to storing, so it can't
		// overwrite this raise with a count that missed the status.
		p.table.mu.RLock()
		p.table.pressuredPeers.CompareAndSwap(0, 1)
		p.table.mu.RUnlock()
	}
}

// room is what this node may still admit into the peer: the reported room
// less slack, split across the k leader nodes, less what this node has
// admitted since the report. The slack comes off once, before the split, so
// the k shares add up to at most room - slack. A room at or below the slack
// has no share. ok is false unless the peer is fresh, pressured and not
// excluded.
func (p *peerPressureState) room(now time.Time, slack int64) (room int64, ok bool) {
	p.mu.Lock()
	s, excluded := p.status, p.excluded
	p.mu.Unlock()
	if !s.pressured || excluded || now.Sub(s.at) > pressureFresh {
		return 0, false
	}
	return max(s.room-slack, 0)/s.k - (p.debited.Load() - s.base), true
}

// standing reports a fresh peer's last room and whether it is excluded. ok is
// false when there is no fresh status.
func (t *peerPressureTable) standing(id uint64, now time.Time) (room int64, excluded, ok bool) {
	t.mu.RLock()
	p := t.peers[id]
	t.mu.RUnlock()
	if p == nil {
		return 0, false, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if now.Sub(p.status.at) > pressureFresh {
		return 0, false, false
	}
	return p.status.room, p.excluded, true
}

// refresh recounts the fresh pressured peers.
func (t *peerPressureTable) refresh(now time.Time) {
	var count int32
	t.mu.Lock()
	for _, p := range t.peers {
		if _, ok := p.room(now, 0); ok {
			count++
		}
	}
	t.pressuredPeers.Store(count)
	t.mu.Unlock()
}

// pressure reports whether any member other than self is fresh and pressured,
// and the least room among them, net of slack (see room). Without one it
// costs a single atomic load.
func (t *peerPressureTable) pressure(members []uint64, self uint64, slack int64, now time.Time) (bool, int64) {
	if t.pressuredPeers.Load() == 0 {
		return false, math.MaxInt64
	}
	pressured, least := false, int64(math.MaxInt64)
	for _, id := range members {
		if id == self {
			continue
		}
		t.mu.RLock()
		p := t.peers[id]
		t.mu.RUnlock()
		if p == nil {
			continue
		}
		if room, ok := p.room(now, slack); ok {
			pressured, least = true, min(least, room)
		}
	}
	return pressured, least
}

// debit admits a bounded command of n bytes into a group with these members:
// every fresh pressured member must have n of room left after the slack and
// the split (see room). On success n is charged to every member other than
// self.
func (t *peerPressureTable) debit(members []uint64, self uint64, n, slack int64, now time.Time) bool {
	t.admitMu.Lock()
	defer t.admitMu.Unlock()
	for _, id := range members {
		if id == self {
			continue
		}
		if room, ok := t.peer(id).room(now, slack); ok && room < n {
			return false
		}
	}
	for _, id := range members {
		if id != self {
			t.peer(id).debited.Add(n)
		}
	}
	return true
}

// PressureStatus is the 10-byte beacon appended to a successful Raft batch
// response: flags, the journal's bounded room, and k.
func (n *Node) PressureStatus() []byte {
	if n.journal == nil {
		return nil
	}
	pressured, room := n.journal.PressureRoom()
	return encodePressureStatus(pressured, true, room, int(n.pressure.leaders.Load()))
}

// voters returns the voters of a shard's group, or nil if it isn't open.
func (n *Node) voters(id uint64) []uint64 {
	if g := n.group(id); g != nil {
		return g.Voters()
	}
	return nil
}

// peerPressure builds the clusterraft hooks for one data shard.
func (n *Node) peerPressure(id uint64) (func() (bool, int64), func(size, slack int64) bool) {
	if id == catalogID || id == authGroupID || id == mqttGroupID {
		return nil, nil
	}
	self := n.cfg.Peer.ID
	return func() (bool, int64) {
			if n.pressure.pressuredPeers.Load() == 0 {
				return false, math.MaxInt64
			}
			return n.pressure.pressure(n.voters(id), self, clusterraft.PeerBoundedSlack, time.Now())
		}, func(size, slack int64) bool {
			return n.pressure.debit(n.voters(id), self, size, slack, time.Now())
		}
}

// pressureLoop recounts pressured peers and this node's leader nodes, and
// hands off this node's shards while it has no bounded room, off the
// loop so a slow transfer doesn't hold up the recount.
func (n *Node) pressureLoop() {
	defer n.wg.Done()
	tick := time.NewTicker(pressureInterval)
	defer tick.Stop()
	var lastStepDown time.Time
	for {
		select {
		case <-n.ctx.Done():
			return
		case now := <-tick.C:
			n.pressure.refresh(now)
			n.pressure.leaders.Store(n.leaderNodes())
			n.pressure.voters.Store(n.voterNodes())
			if now.Sub(lastStepDown) >= stepDownInterval && n.steppingDown.CompareAndSwap(false, true) {
				lastStepDown = now
				n.wg.Go(func() {
					defer n.steppingDown.Store(false)
					n.stepDownPastRefusal(now)
				})
			}
		}
	}
}

func (n *Node) leaderNodes() int32 {
	leaders := make(map[uint64]struct{})
	n.groupsMu.RLock()
	for _, g := range n.groups {
		if lead := g.Leader(); lead != 0 {
			leaders[lead] = struct{}{}
		}
	}
	n.groupsMu.RUnlock()
	return int32(max(1, len(leaders)))
}

func (n *Node) voterNodes() int32 {
	voters := make(map[uint64]struct{})
	n.groupsMu.RLock()
	for _, g := range n.groups {
		for _, id := range g.Voters() {
			voters[id] = struct{}{}
		}
	}
	n.groupsMu.RUnlock()
	return int32(max(1, len(voters)))
}

// PublishWindowRoom is how many bytes this node's publish windows may keep in
// flight together: its journal's room below the pressure line, split among the
// voters of the groups it hosts, since every voter's connections can publish
// into those groups at once. A leader charges an entry only until its own
// append and the other voters not until it reaches them, so without this the
// nodes' windows together fill the band above the pressure line that
// dead-letter moves need.
func (n *Node) PublishWindowRoom() int64 {
	if n.journal == nil {
		return math.MaxInt64
	}
	return n.journal.PublishRoom() / int64(max(1, n.pressure.voters.Load()))
}
