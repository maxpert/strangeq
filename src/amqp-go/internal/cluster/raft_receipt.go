package cluster

import (
	"context"
	"errors"
	"sync"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// An inbox is bounded by its messages and bytes, not by its batches: a stream
// frame is one batch and often one message, and Raft keeps 64 appends in
// flight to a follower (MaxInflightMsgs), so a bound in batches refuses the
// heartbeat behind a full append window whenever the group pauses. A refusal
// discards every frame of the group on the wire and costs Raft a probe.
const (
	raftGroupInboxCount   = 1024
	raftNodeInboxCount    = 4096
	raftGroupInboxBytes   = maxWireBytes + (1 << 20)
	raftNodeInboxBytes    = 2 * raftGroupInboxBytes
	raftInboxMessageBytes = 256
	raftInboxEntryBytes   = 128
)

type raftReceipts struct {
	mu     sync.Mutex
	groups map[*clusterraft.Group]*raftInbox
	count  int
	bytes  uint64
}

type raftInbox struct {
	batches chan raftInboundBatch
	count   int
	bytes   uint64
}

type raftInboundBatch struct {
	messages []*pb.Message
	bytes    uint64
	done     chan error // Only a batch containing a snapshot waits for Step.
}

// Raft accepts a peer batch into the local group's bounded FIFO and takes
// ownership of the decoded messages. Snapshot receipts retain the durable
// completion required by the sender's ReportSnapshot path.
func (n *Node) Raft(ctx context.Context, id uint64, messages []*pb.Message) error {
	group := n.group(id)
	if group == nil {
		return ErrUnavailable
	}
	v := n.view()
	if !n.enrolled(v) {
		return ErrUnavailable
	}
	batch, err := n.prepareRaftBatch(v, group, messages)
	if err != nil {
		return err
	}
	if err := prepareSnapshotTokens(group, batch.messages); err != nil {
		return err
	}
	if err := n.admitRaftBatch(ctx, id, group, batch); err != nil {
		return err
	}
	if batch.done == nil {
		return nil
	}
	select {
	case err := <-batch.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *Node) prepareRaftBatch(v view, group *clusterraft.Group, messages []*pb.Message) (raftInboundBatch, error) {
	if len(messages) == 0 || len(messages) > raftGroupInboxCount {
		return raftInboundBatch{}, errors.New("invalid Raft batch message count")
	}
	batch := raftInboundBatch{messages: messages}
	var encoded uint64 = 10
	for _, message := range messages {
		if message == nil || message.GetTo() != n.cfg.Peer.ID ||
			message.GetFrom() == message.GetTo() || address(v, message.GetFrom()) == "" {
			return raftInboundBatch{}, errors.New("invalid Raft sender or recipient")
		}
		typ := message.GetType()
		if !validRaftPeerType(typ) || len(message.GetResponses()) != 0 {
			return raftInboundBatch{}, errors.New("invalid Raft peer message type or storage response")
		}
		size := uint64(proto.Size(message))
		encoded += size + 4
		batch.bytes += size + raftInboxMessageBytes + uint64(len(message.GetEntries()))*raftInboxEntryBytes
		if encoded > maxWireBytes || batch.bytes > raftGroupInboxBytes {
			return raftInboundBatch{}, clusterraft.ErrTooLarge
		}
		if err := group.CheckPeerInputSize(message, size); err != nil {
			return raftInboundBatch{}, err
		}
		if typ == pb.MsgSnap && batch.done == nil {
			batch.done = make(chan error, 1)
		}
	}
	return batch, nil
}

func validRaftPeerType(kind pb.MessageType) bool {
	switch kind {
	case pb.MsgApp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp,
		pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgSnap, pb.MsgTimeoutNow:
		return true
	default:
		return false
	}
}

func (n *Node) admitRaftBatch(ctx context.Context, id uint64, group *clusterraft.Group, batch raftInboundBatch) error {
	r := &n.receipts
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if n.ctx.Err() != nil || n.group(id) != group {
		return ErrUnavailable
	}
	select {
	case <-group.Done():
		return ErrUnavailable
	default:
	}
	count := len(batch.messages)
	if r.count+count > raftNodeInboxCount || r.bytes+batch.bytes > raftNodeInboxBytes {
		return clusterraft.ErrBusy
	}
	inbox := r.groups[group]
	if inbox == nil {
		if r.groups == nil {
			r.groups = make(map[*clusterraft.Group]*raftInbox)
		}
		inbox = &raftInbox{batches: make(chan raftInboundBatch, raftGroupInboxCount)}
		r.groups[group] = inbox
		n.wg.Add(1)
		go n.runRaftInbox(group, inbox)
	}
	if inbox.count+count > raftGroupInboxCount || inbox.bytes+batch.bytes > raftGroupInboxBytes {
		return clusterraft.ErrBusy
	}
	// Every queued batch holds a message that inbox.count still counts, so
	// the channel has a free slot whenever the count bound passes.
	inbox.batches <- batch
	inbox.count += count
	inbox.bytes += batch.bytes
	r.count += count
	r.bytes += batch.bytes
	return nil
}

func (n *Node) runRaftInbox(group *clusterraft.Group, inbox *raftInbox) {
	defer n.wg.Done()
	defer n.closeRaftInbox(group, inbox)
	for n.ctx.Err() == nil {
		select {
		case <-n.ctx.Done():
			return
		case <-group.Done():
			return
		case batch := <-inbox.batches:
			err := n.stepRaftBatch(group, batch)
			n.receipts.mu.Lock()
			n.receipts.release(inbox, batch)
			n.receipts.mu.Unlock()
			if batch.done != nil {
				batch.done <- err
			}
		}
	}
}

func (n *Node) closeRaftInbox(group *clusterraft.Group, inbox *raftInbox) {
	r := &n.receipts
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.groups, group)
	for len(inbox.batches) != 0 {
		batch := <-inbox.batches
		r.release(inbox, batch)
		if batch.done != nil {
			batch.done <- ErrUnavailable
		}
	}
}

func (r *raftReceipts) release(inbox *raftInbox, batch raftInboundBatch) {
	count := len(batch.messages)
	inbox.count -= count
	inbox.bytes -= batch.bytes
	r.count -= count
	r.bytes -= batch.bytes
}

func (n *Node) stepRaftBatch(group *clusterraft.Group, batch raftInboundBatch) error {
	ctx, cancel := context.WithTimeout(n.ctx, requestTimeout)
	defer cancel()
	for _, message := range batch.messages {
		if err := ctx.Err(); err != nil {
			return err
		}
		if message.GetType() == pb.MsgApp && len(message.GetEntries()) != 0 && n.dropAppends.Load() {
			continue
		}
		if from := n.dropFrom.Load(); from != 0 && message.GetFrom() == from {
			continue
		}
		err := group.Step(ctx, message)
		if errors.Is(err, clusterraft.ErrBusy) {
			err = retryRaftStep(ctx, group, message)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// A raftStepper is the part of a clusterraft.Group the inbox steps into.
type raftStepper interface {
	Step(ctx context.Context, message *pb.Message) error
	BusyDone() <-chan struct{}
	Done() <-chan struct{}
}

// retryRaftStep keeps a busy message at the head of the inbox and steps it
// again the moment the group's write in flight ends. A follower with a
// backlog takes one buffer of input per journal write, so anything slower
// than the write itself caps how fast it can catch up: a retry on a 5 ms tick
// held it to one buffer per tick, under the rate of a fast leader, and a
// follower that once fell behind never returned. A message still busy with
// nothing in flight is dropped, and Raft sends it again.
func retryRaftStep(ctx context.Context, group raftStepper, message *pb.Message) error {
	for {
		passed := group.BusyDone()
		if passed == nil {
			return group.Step(ctx, message)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-group.Done():
			return ErrUnavailable
		case <-passed:
		}
		if err := group.Step(ctx, message); !errors.Is(err, clusterraft.ErrBusy) {
			return err
		}
	}
}

// RaftStreamOpen admits a peer's stream: it must be addressed to this node
// by an enrolled peer.
func (n *Node) RaftStreamOpen(sender, receiver uint64) error {
	if receiver != n.cfg.Peer.ID || sender == receiver || address(n.view(), sender) == "" {
		return ErrUnavailable
	}
	return nil
}

// RaftStream is Raft for one frame of sender's stream. A sender that left
// the membership, or a message that claims another sender, ends the stream.
func (n *Node) RaftStream(ctx context.Context, sender, id uint64, messages []*pb.Message) error {
	if address(n.view(), sender) == "" {
		return clusterwire.ErrRaftStreamClosed
	}
	for _, message := range messages {
		if message.GetFrom() != sender {
			return clusterwire.ErrRaftStreamClosed
		}
	}
	return n.Raft(ctx, id, messages)
}

// RaftStreamRoom reports whether the group's inbox could take a frame of
// this many wire bytes now. It spares reading and decoding most frames that
// would be refused, not all: admission also charges every message and entry
// a fixed overhead and counts messages, so a frame that passes here can
// still be refused once decoded.
func (n *Node) RaftStreamRoom(id uint64, size int64) bool {
	group := n.group(id)
	if group == nil {
		return false
	}
	r := &n.receipts
	r.mu.Lock()
	defer r.mu.Unlock()
	frame := uint64(size) //nolint:gosec // size is a decoded frame length, a uint32
	if r.bytes+frame > raftNodeInboxBytes {
		return false
	}
	inbox := r.groups[group]
	return inbox == nil || inbox.bytes+frame <= raftGroupInboxBytes && inbox.count < raftGroupInboxCount
}
