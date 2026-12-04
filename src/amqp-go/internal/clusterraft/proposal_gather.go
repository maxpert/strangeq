package clusterraft

import (
	"errors"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	raftAppendMessageBytes = 1 << 20
	raftInflightMessages   = 64
)

func (g *Group) proposeOrdinary(command []byte, gather time.Duration) error {
	previous := g.takeGatheredProposal()
	if previous == nil {
		if gather > 0 && g.appending == nil {
			g.gatheredProposal = command
			g.scheduleProposalGather(gather)
			return nil
		}
		return g.proposeCommand(command)
	}
	// Submit both entries before Raft emits the first replication message.
	// Leave room for both entries' protobuf fields.
	if len(previous)+len(command) <= raftAppendMessageBytes-64 {
		err := g.node.Step(&pb.Message{
			Type: pb.MsgProp.Enum(), From: new(g.cfg.ID),
			Entries: []*pb.Entry{{Data: previous}, {Data: command}},
		})
		if err == nil {
			g.noteProposed(2)
		}
		if !errors.Is(err, raft.ErrProposalDropped) {
			g.finishRejectedGatheredProposal(previous, err)
			return err
		}
	}
	// A rejected vector appended neither entry. Preserve per-command
	// admission when only one fits in the remaining Raft allowance.
	g.finishRejectedGatheredProposal(previous, g.proposeCommand(previous))
	err := g.proposeCommand(command)
	if err != nil {
		// The prior proposal might still have been accepted and needs a drive.
		if driveErr := g.drive(false); driveErr != nil {
			return driveErr
		}
	}
	return err
}

func (g *Group) flushGatheredProposal() {
	if command := g.takeGatheredProposal(); command != nil {
		g.finishRejectedGatheredProposal(command, g.proposeCommand(command))
	}
}

func (g *Group) proposeCommand(command []byte) error {
	err := g.node.Propose(command)
	if err == nil {
		g.noteProposed(1)
	}
	return err
}

// noteProposed stamps n commands RawNode just accepted. Proposals are not
// forwarded, so only a leader stamps.
func (g *Group) noteProposed(n int) {
	now := time.Now()
	for range n {
		g.proposedAt = append(g.proposedAt, now)
	}
}

// noteProposalsSent records the wait of every stamped command once a Ready
// takes their entries: an append holds every unstable entry, and the leader's
// MsgApp for an entry is emitted in the Ready that holds it. A replica that
// lost leadership drops its stamps unrecorded, since a new leader can replace
// those entries.
func (g *Group) noteProposalsSent(storage *pb.Message) {
	if len(g.proposedAt) == 0 || len(storage.GetEntries()) == 0 {
		return
	}
	if g.node.BasicStatus().RaftState == raft.StateLeader {
		now := time.Now()
		for _, at := range g.proposedAt {
			g.store.node.writer.stats.proposeSend.observe(now.Sub(at))
		}
	}
	g.proposedAt = g.proposedAt[:0]
}

func (g *Group) finishRejectedGatheredProposal(command []byte, err error) {
	if err == nil {
		return
	}
	id := key(command[:len(key{})])
	if waiting := g.pending[id]; waiting != nil {
		delete(g.pending, id)
		if errors.Is(err, raft.ErrProposalDropped) {
			err = errors.Join(ErrBusy, err)
		}
		waiting <- response{err: err}
	}
}

func (g *Group) scheduleProposalGather(window time.Duration) {
	var timer *time.Timer
	timer = time.AfterFunc(window, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		var err error
		defer g.stopOnStoreReadError(&err)
		if g.proposalGather == timer && g.stopped() == nil {
			err = g.drive(false)
		}
	})
	g.proposalGather = timer
}

func (g *Group) takeGatheredProposal() []byte {
	command := g.gatheredProposal
	if g.proposalGather != nil {
		g.proposalGather.Stop()
		g.proposalGather, g.gatheredProposal = nil, nil
	}
	return command
}
