package clusterraft

import (
	"errors"
	"fmt"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

type appendJob struct {
	write         readyWrite
	append, apply *pb.Message
	snapshots     []*pb.Message
	done          chan struct{}
	bounded       int64 // charge for bounded commands in this append, under g.mu
	inbound       int64 // charge for peer appends in this append, under g.mu
}

// flush owns the consensus and application state. It accepts only one append
// job at a time. Ordinary outbound messages have no storage dependency and
// may leave before the job. Responses inside storage messages stay ordered.
func (g *Group) flush(syncWrites bool) error {
	for g.appending == nil && g.node.HasReady() {
		ready := g.node.Ready()
		g.recordReadStates(ready.ReadStates)
		// A Ready holds every unstable entry, so it holds the entries these
		// charges were taken for.
		charge, inbound := g.boundedQueued, g.inboundQueued
		g.boundedQueued, g.inboundQueued = 0, 0
		job := &appendJob{}
		var delta journalGroupDelta
		for _, message := range ready.Messages {
			switch message.GetType() {
			case pb.MsgStorageAppend:
				job.append = message
			case pb.MsgStorageApply:
				job.apply = message
			case pb.MsgSnap:
				// An apply can advance the membership configuration. Check
				// snapshot freshness after applying the preceding entries.
				job.snapshots = append(job.snapshots, message)
			default:
				g.send(message)
			}
		}
		g.noteProposalsSent(job.append)
		if job.append == nil {
			g.releaseCharges(charge, inbound)
		} else {
			write, err := g.store.planReady(raft.Ready{
				Entries: job.append.GetEntries(), Snapshot: job.append.GetSnapshot(),
				HardState: &pb.HardState{Term: job.append.Term, Vote: job.append.Vote, Commit: job.append.Commit},
				MustSync:  ready.MustSync,
			})
			if err != nil {
				g.releaseCharges(charge, inbound)
				return fmt.Errorf("plan raft append: %w", err)
			}
			if g.cfg.DeferJournalCommit &&
				!syncWrites && len(job.append.GetResponses()) == 0 && g.store.deferCommit(write) {
				// The journal already holds the entries this update commits.
				job.append = nil
				g.releaseCharges(charge, inbound)
			} else {
				job.write = write
				// Replacements and snapshot installs change previously visible
				// keys. Keep those writes exclusive with all Raft storage reads.
				if !syncWrites && !write.replacesLog && needsDurableWrite(write.ready) {
					jobs := g.appendJobs
					if g.overlapsLocalApply() {
						if err := g.prepareOverlappingAppend(job); err != nil {
							g.releaseCharges(charge, inbound)
							return err
						}
						jobs = g.overlapJobs
					}
					job.done = make(chan struct{})
					job.bounded, job.inbound = charge, inbound
					g.appending = job
					jobs <- job
					return g.applyAtTake(job)
				}
				delta, err = g.store.persistReady(write)
				g.releaseCharges(charge, inbound)
				if err != nil {
					return fmt.Errorf("persist raft entries: %w", err)
				}
			}
		}
		if err := g.finishReady(job, delta, syncWrites); err != nil {
			return err
		}
	}
	return nil
}

func (g *Group) overlapsLocalApply() bool {
	return g.cfg.DeferJournalCommit && !g.store.node.writer.durability.processAllowed() && g.soleVoter()
}

// soleVoter reports whether this replica is the whole applied configuration:
// the only voter, with no joint half, learner or pending learner.
func (g *Group) soleVoter() bool {
	conf := g.conf
	voters := conf.GetVoters()
	return len(voters) == 1 && voters[0] == g.cfg.ID &&
		len(conf.GetVotersOutgoing()) == 0 && len(conf.GetLearners()) == 0 &&
		len(conf.GetLearnersNext()) == 0 && !conf.GetAutoLeave()
}

func (g *Group) earlyApplyMessage(job *appendJob) *pb.Message {
	if !g.cfg.DeferJournalCommit {
		return nil
	}
	for _, entry := range job.apply.GetEntries() {
		if entry.GetType() != pb.EntryNormal {
			return nil
		}
	}
	return job.apply
}

func (g *Group) prepareOverlappingAppend(job *appendJob) error {
	entries := g.earlyApplyMessage(job).GetEntries()
	for i, entry := range entries {
		if entry.GetIndex() != g.applied+uint64(i)+1 ||
			(len(entry.GetData()) != 0 && len(entry.GetData()) < len(key{})) {
			// Apply the valid prefix and surface the structural error without
			// starting a successor write behind it.
			return g.applyAtTake(job)
		}
	}
	if len(entries) == 0 || len(job.write.ready.Entries) == 0 {
		return nil
	}
	// A machine error must leave a restartable prefix even if the
	// successor has already synced. Apply raises the rest of the commit
	// floor as it succeeds.
	floor := max(g.applied, g.store.state.hard.GetCommit())
	if previous := job.write.hard; previous.GetCommit() > floor {
		hard := &pb.HardState{Term: previous.Term, Vote: previous.Vote, Commit: new(floor)}
		job.write.hard, job.write.ready.HardState = hard, hard
	}
	return nil
}

// applyAtTake applies the committed entries of a Ready right after its append
// went to the writer, and answers their proposers. Raft hands out only entries
// that are already published, and the commit covering them is in this job's
// write or in the floor raised here, so no group state is journaled and no
// checkpoint can pass them before the job publishes. Only data shards defer
// commit records. A Ready with a configuration entry keeps the ordinary path,
// where applying journals the commit first at a point with no job in flight.
// The caller holds g.mu.
func (g *Group) applyAtTake(job *appendJob) error {
	apply := g.earlyApplyMessage(job)
	if apply == nil {
		return nil
	}
	var err error
	for _, entry := range apply.GetEntries() {
		if err = g.apply(entry); err != nil {
			break
		}
	}
	// Also after a failed apply: entries already answered must not be lost to
	// a close that abandons this job.
	g.store.raiseCommitFloor(g.applied)
	if err != nil {
		return err
	}
	job.apply = nil
	return g.releaseResponses(apply)
}

// Two workers can take eligible appends. When one completes an append and
// applies earlier entries inline, the other can take its successor. The
// appending slot and group lock still admit only one physical write at a time.
func (g *Group) runWriter(ordinary, overlap <-chan *appendJob) {
	for {
		var job *appendJob
		select {
		case <-g.done:
			return
		case <-g.storeFailed:
			g.mu.Lock()
			g.stopped()
			g.mu.Unlock()
			return
		case job = <-ordinary:
		case job = <-overlap:
		}
		delta, err := g.store.persistReady(job.write)
		if err := g.finishAppend(job, delta, err); err != nil {
			return
		}
	}
}

func (g *Group) finishAppend(job *appendJob, delta journalGroupDelta, persistErr error) (err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	defer close(job.done)
	defer g.stopOnStoreReadError(&err)
	// Release before finishReady: apply answers the proposers, and a
	// returned Propose must see its charge gone.
	g.releaseCharges(job.bounded, job.inbound)
	job.bounded, job.inbound = 0, 0
	g.appending = nil
	g.bufferedOps, g.bufferedBytes = 0, 0
	if persistErr != nil {
		failure := fmt.Errorf("persist raft entries: %w", persistErr)
		if g.terminal != nil {
			g.terminalCause = errors.Join(g.terminalCause, failure)
			return g.terminalCause
		}
		g.stop(failure)
		return failure
	}
	if g.terminal != nil {
		return g.terminal
	}
	if err := g.finishReady(job, delta, g.exclusiveWaiters > 0); err != nil {
		g.stop(err)
		return err
	}
	// Complete the Ready work already admitted behind this write. An
	// exclusive waiter closed ordinary admission and needs a fully idle
	// writer before changing the visible log range.
	return g.drive(g.exclusiveWaiters > 0)
}

func (g *Group) finishReady(job *appendJob, delta journalGroupDelta, syncWrites bool) error {
	if err := g.stopped(); err != nil {
		return err
	}
	if job.append != nil {
		g.store.publishReady(job.write, delta)
		if snapshot := job.append.GetSnapshot(); !raft.IsEmptySnap(snapshot) {
			if err := g.restore(snapshot); err != nil {
				return err
			}
		}
		if job.write.replacesLog {
			g.logBytes, g.appliedLogBytes = g.store.remainingLogBytes(g.applied)
		} else {
			for _, entry := range job.append.GetEntries() {
				g.logBytes += uint64(proto.Size(entry))
			}
		}
		if err := g.releaseResponses(job.append); err != nil {
			return err
		}
	}
	if job.apply != nil {
		for _, entry := range job.apply.GetEntries() {
			if err := g.apply(entry); err != nil {
				return err
			}
		}
		if err := g.releaseResponses(job.apply); err != nil {
			return err
		}
	}
	// Membership and learner snapshot freshness still use the synchronous
	// path. Only staged blob I/O for a routine journal checkpoint can overlap
	// appends, and publication waits for this Ready's delta to be visible.
	if err := g.maintainCheckpoint(syncWrites || len(job.snapshots) != 0); err != nil {
		return err
	}
	for _, message := range job.snapshots {
		g.send(message)
	}
	return nil
}

func (g *Group) releaseResponses(job *pb.Message) error {
	for _, response := range job.GetResponses() {
		if response.GetTo() == g.cfg.ID {
			if err := g.node.Step(response); err != nil && !errors.Is(err, raft.ErrStepPeerNotFound) {
				return err
			}
		} else {
			g.send(response)
		}
	}
	return nil
}

func (g *Group) send(message *pb.Message) {
	if notice := g.matchedCommitHeartbeat(message); notice != nil {
		message = notice
	}
	if message.GetType() == pb.MsgSnap && message.GetSnapshot().GetMetadata().GetIndex() < g.configIndex {
		g.staleSnapDrops.Add(1)
		g.node.ReportSnapshot(message.GetTo(), raft.SnapshotFailure)
		return
	}
	if err := g.cfg.Send(message); err != nil {
		if message.GetType() == pb.MsgSnap {
			g.node.ReportSnapshot(message.GetTo(), raft.SnapshotFailure)
		} else {
			g.node.ReportUnreachable(message.GetTo())
		}
	}
}

// A follower's earlier append response already proves this prefix durable.
// The pinned Raft implementation sends the same bounded commit index in its
// ordinary heartbeats. Empty appends used for probing or recovering inflights
// must still receive their ordinary append responses.
func (g *Group) matchedCommitHeartbeat(message *pb.Message) *pb.Message {
	if !g.cfg.DeferJournalCommit || message.GetType() != pb.MsgApp ||
		message.GetFrom() != g.cfg.ID || message.GetTo() == g.cfg.ID ||
		len(message.GetEntries()) != 0 || len(message.GetContext()) != 0 || !raft.IsEmptySnap(message.GetSnapshot()) ||
		message.GetCommit() == 0 || message.GetCommit() > message.GetIndex() {
		return nil
	}
	status := g.node.BasicStatus()
	if status.RaftState != raft.StateLeader || status.GetTerm() != message.GetTerm() || status.GetCommit() < message.GetCommit() {
		return nil
	}
	// Keep the first commit notification of a new term on the ordinary
	// append path. Startup and membership recovery already use that fence.
	if term, err := g.store.Term(min(g.applied, message.GetCommit()-1)); err != nil || term != status.GetTerm() {
		return nil
	}
	matched := false
	g.node.WithProgress(func(id uint64, typ raft.ProgressType, progress tracker.Progress) {
		if id == message.GetTo() && typ == raft.ProgressTypePeer && progress.RecentActive &&
			progress.State == tracker.StateReplicate && !progress.IsPaused() {
			matched = progress.Next != 0 && progress.Next-1 == progress.Match && message.GetIndex() == progress.Match
		}
	})
	if !matched {
		return nil
	}
	return &pb.Message{
		Type: pb.MsgHeartbeat.Enum(), From: message.From, To: message.To,
		Term: message.Term, Commit: message.Commit,
	}
}
