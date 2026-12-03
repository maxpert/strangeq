package clusterwire

import (
	"context"
	"encoding/binary"
	"sync"
)

const (
	raftOrderBytes = 24
	maxRaftLanes   = 4096
)

// RaftSequence places one batch in a sender lane's ordered stream. Lane names
// the stream for one life of the sender, Epoch restarts it after a failed
// batch, and Seq counts the batches of an epoch from 0.
type RaftSequence struct{ Lane, Epoch, Seq uint64 }

func (at RaftSequence) encode() []byte {
	prefix := make([]byte, raftOrderBytes)
	binary.BigEndian.PutUint64(prefix[0:8], at.Lane)
	binary.BigEndian.PutUint64(prefix[8:16], at.Epoch)
	binary.BigEndian.PutUint64(prefix[16:24], at.Seq)
	return prefix
}

func decodeRaftSequence(prefix []byte) RaftSequence {
	return RaftSequence{
		Lane: binary.BigEndian.Uint64(prefix[0:8]), Epoch: binary.BigEndian.Uint64(prefix[8:16]),
		Seq: binary.BigEndian.Uint64(prefix[16:24]),
	}
}

// raftOrder hands a lane's batches to the handler in sequence order, although
// their requests overlap on the wire and arrive on different connections.
type raftOrder struct {
	mu    sync.Mutex
	lanes map[uint64]*raftLaneOrder
	clock uint64
}

type raftLaneOrder struct {
	epoch, next, used uint64
	moved             chan struct{} // closed when next or epoch changes
}

// enter returns once the batch is the lane's next one, or nil if it can't be:
// it is behind the lane, from an older epoch, starts no stream the server
// knows, or its turn did not come before ctx ended. The caller hands the
// batch to the handler and then calls leave.
func (o *raftOrder) enter(ctx context.Context, at RaftSequence) *raftLaneOrder {
	o.mu.Lock()
	defer o.mu.Unlock()
	lane := o.lanes[at.Lane]
	if lane == nil {
		// A sender opens a stream, or an epoch, with batch 0 alone and waits
		// for its answer. Any other batch here means this server lost the
		// lane: refusing it makes the sender start a new epoch.
		if at.Seq != 0 {
			return nil
		}
		if o.lanes == nil {
			o.lanes = make(map[uint64]*raftLaneOrder)
		}
		if len(o.lanes) >= maxRaftLanes {
			o.evict()
		}
		lane = &raftLaneOrder{epoch: at.Epoch, moved: make(chan struct{})}
		o.lanes[at.Lane] = lane
	}
	for {
		o.clock++
		lane.used = o.clock
		if at.Epoch > lane.epoch && at.Seq == 0 {
			lane.epoch, lane.next = at.Epoch, 0
			lane.wake()
		}
		if at.Epoch != lane.epoch || at.Seq < lane.next {
			return nil
		}
		if at.Seq == lane.next {
			return lane
		}
		moved := lane.moved
		o.mu.Unlock()
		select {
		case <-moved:
			o.mu.Lock()
		case <-ctx.Done():
			o.mu.Lock()
			return nil
		}
	}
}

// leave moves the lane past a batch that entered, whatever the handler said:
// a refused batch is a loss, which Raft repairs, and never a reorder.
func (o *raftOrder) leave(lane *raftLaneOrder, at RaftSequence) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if lane.epoch == at.Epoch && lane.next == at.Seq {
		lane.next++
		lane.wake()
	}
}

func (lane *raftLaneOrder) wake() {
	close(lane.moved)
	lane.moved = make(chan struct{})
}

// evict forgets the least recently used lane. A sender still using it is
// refused once and starts a new epoch.
func (o *raftOrder) evict() {
	var oldest uint64
	for id, lane := range o.lanes {
		if other := o.lanes[oldest]; other == nil || lane.used < other.used {
			oldest = id
		}
	}
	delete(o.lanes, oldest)
}
