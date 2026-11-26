package cluster

import (
	"context"
	"sync"
	"time"
)

// indexedStatePeerProtocolOffset fences peers that cannot apply the indexed
// queue state (machine version 1).
const indexedStatePeerProtocolOffset = 32

// refMovePeerProtocolOffset fences peers that cannot apply machine version 2
// (by-reference dead-letter moves, kind 25).
const refMovePeerProtocolOffset = 64

// crossShardLendPeerProtocolOffset fences peers that cannot apply machine
// version 3 (cross-shard dead-letter loans, kinds 26 and 27, the peer pressure
// status and the borrowed-body read).
const crossShardLendPeerProtocolOffset = 8

// publishDedupPeerProtocolOffset fences peers that cannot apply machine
// version 4 (tagged publishes and the publish fence, kind 28).
const publishDedupPeerProtocolOffset = 8

// pipelinesPeerProtocolOffset fences peers that cannot apply machine version 5
// (the 1024-sequence dedup window, the publish predecessor and the session
// outcome ring).
const pipelinesPeerProtocolOffset = 8

// orderedSubmitPeerProtocolOffset fences peers that cannot serve the streamed
// two-phase command path (accepted byte, then the reply frame). The offset only
// has to exceed the highest experimental peer protocol (5), so the sums of
// different capability sets never collide.
const orderedSubmitPeerProtocolOffset = 8

// pushAssignmentsPeerProtocolOffset fences peers that cannot apply machine
// version 6 (assignment sessions on the default machine) or answer the
// leader-parked assignment poll on the wait path.
const pushAssignmentsPeerProtocolOffset = 8

// upgradeTerms remembers, per group, the leader term whose upgrade proposal
// succeeded. A new term proposes again, which is harmless because the machine
// applies max(Version, v).
type upgradeTerms struct {
	mu    sync.Mutex
	terms map[uint64]uint64
}

func (u *upgradeTerms) due(id, term uint64) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.terms[id] != term
}

func (u *upgradeTerms) record(id, term uint64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.terms == nil {
		u.terms = map[uint64]uint64{}
	}
	u.terms[id] = term
}

// proposeUpgrade proposes the upgrade command and records the term only when
// the proposal succeeds, so a failure or timeout is retried on the next tick.
func (u *upgradeTerms) proposeUpgrade(ctx context.Context, id, term uint64, command []byte, propose func(context.Context, []byte) ([]byte, error)) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err := propose(ctx, command); err == nil {
		u.record(id, term)
	}
}
