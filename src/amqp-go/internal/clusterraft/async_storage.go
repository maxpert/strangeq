package clusterraft

import (
	"errors"
	"fmt"
	"slices"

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
	mustSync      bool
	// leaderTerm is the term this node led when it took every Ready of the
	// job, else 0. ticks is the job's age in ticks while it is in flight.
	leaderTerm uint64
	ticks      int
	// Inputs admitted behind a write in flight that this batch holds.
	bufferedOps   int
	bufferedBytes uint64
	// delta is filled by the journal writer once the write is durable.
	delta journalGroupDelta
	// The submitter's hand-off to the completer.
	submitted submittedReady
	submitErr error
}

// earlyTakeTicks bounds the age of a write in flight that early takes may
// pass: a leader whose disk stalls goes silent after one heartbeat interval,
// as it does without them, so its followers can elect another.
const earlyTakeTicks = heartbeatTick

// flush owns the consensus and application state. Ordinary outbound messages
// have no storage dependency and may leave before the job. Responses inside
// storage messages stay ordered: work parked behind the jobs in flight is
// planned before any later Ready, and jobs publish in the order planned.
func (g *Group) flush(syncWrites bool) error {
	if g.appending != nil {
		if err := g.takeEarly(syncWrites); err != nil {
			return err
		}
		return g.submitParked(syncWrites)
	}
	for g.appending == nil {
		job, batch := g.parked, g.parked != nil
		g.parked = nil
		if batch {
			g.raiseParkedCommit(job)
		} else if g.node.HasReady() {
			job = g.takeReady()
		} else {
			return nil
		}
		var delta journalGroupDelta
		if job.append == nil {
			g.releaseCharges(job.bounded, job.inbound)
		} else {
			write, err := g.store.planReady(raft.Ready{
				Entries: job.append.GetEntries(), Snapshot: job.append.GetSnapshot(),
				HardState: &pb.HardState{Term: job.append.Term, Vote: job.append.Vote, Commit: job.append.Commit},
				MustSync:  job.mustSync,
			})
			if err != nil {
				g.releaseCharges(job.bounded, job.inbound)
				return fmt.Errorf("plan raft append: %w", err)
			}
			if g.cfg.DeferJournalCommit && !syncWrites && g.deferrableResponses(job.append, batch) && g.store.deferCommit(write) {
				// The journal already holds the entries this update commits,
				// and its responses attest entries already published.
				responses := job.append
				job.append = nil
				g.releaseCharges(job.bounded, job.inbound)
				if err := g.releaseResponses(responses); err != nil {
					return err
				}
			} else {
				job.write = write
				// Replacements and snapshot installs change previously visible
				// keys. Keep those writes exclusive with all Raft storage reads.
				if !syncWrites && !write.replacesLog && needsDurableWrite(write.ready) {
					if g.overlapsLocalApply() {
						if err := g.prepareOverlappingAppend(job); err != nil {
							g.releaseCharges(job.bounded, job.inbound)
							return err
						}
					}
					job.done = make(chan struct{})
					status := g.node.BasicStatus()
					if status.RaftState != raft.StateLeader || (batch && job.leaderTerm != status.GetTerm()) {
						job.leaderTerm = 0
					} else {
						job.leaderTerm = status.GetTerm()
					}
					g.store.planSubmitted(&write)
					g.appending = job
					g.traceSubmitted(job)
					g.appendJobs <- job
					return g.applyAtTake(job)
				}
				delta, err = g.store.persistReady(write)
				g.releaseCharges(job.bounded, job.inbound)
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

// submitParked hands the parked batch to the writer behind the writes in
// flight, so its sync starts before theirs return; it publishes after them.
// Only a batch that appends entries and keeps the log, with nothing to apply
// or send after it, is submitted early; any other batch stays parked for
// flush. Every job goes on the one channel, so the writer submits in order.
func (g *Group) submitParked(syncWrites bool) error {
	job := g.parked
	if !g.parkedSubmittable(job, syncWrites) {
		return nil
	}
	g.raiseParkedCommit(job)
	write, err := g.store.planReady(raft.Ready{
		Entries: job.append.GetEntries(), Snapshot: job.append.GetSnapshot(),
		HardState: &pb.HardState{Term: job.append.Term, Vote: job.append.Vote, Commit: job.append.Commit},
		MustSync:  job.mustSync,
	})
	if err != nil {
		g.parked = nil
		g.releaseCharges(job.bounded, job.inbound)
		return fmt.Errorf("plan raft append: %w", err)
	}
	if write.replacesLog || !needsDurableWrite(write.ready) {
		return nil
	}
	g.parked = nil
	job.write = write
	job.done = make(chan struct{})
	if status := g.node.BasicStatus(); status.RaftState != raft.StateLeader || job.leaderTerm != status.GetTerm() {
		job.leaderTerm = 0
	}
	g.store.planSubmitted(&write)
	g.trailing = append(g.trailing, job)
	g.traceSubmitted(job)
	g.appendJobs <- job
	return nil
}

// parkedSubmittable reports whether job, the parked append, may go to the
// submitter behind the trailing writes now: a plain append of entries, room in
// the pipeline, no sync requested, and nothing that needs the writer to itself.
func (g *Group) parkedSubmittable(job *appendJob, syncWrites bool) bool {
	return job != nil && job.append != nil && len(job.append.GetEntries()) != 0 && job.apply == nil &&
		len(job.snapshots) == 0 && 1+len(g.trailing) < cap(g.appendJobs) && !syncWrites &&
		g.exclusiveWaiters == 0 && g.terminal == nil && !g.checkpointDrain && !g.overlapsLocalApply()
}

// takeReady accepts the next Ready. Its ordinary messages leave now; its
// storage messages and snapshots become a job, with the inputs it holds.
func (g *Group) takeReady() *appendJob {
	ready := g.node.Ready()
	g.recordReadStates(ready.ReadStates)
	// A Ready holds every unstable entry, so it holds the entries these
	// charges were taken for.
	job := &appendJob{
		bounded: g.boundedQueued, inbound: g.inboundQueued, mustSync: ready.MustSync,
		bufferedOps: g.bufferedOps, bufferedBytes: g.bufferedBytes,
	}
	g.boundedQueued, g.inboundQueued = 0, 0
	g.bufferedOps, g.bufferedBytes = 0, 0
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
	g.traceTaken(job.append, ready.Messages)
	g.noteProposalsSent(job.append)
	return job
}

// takeEarly takes every Ready while the leader's own write is in flight, so
// its appends reach the followers during that write. Each Ready's storage
// work merges into one parked batch, planned as the next job. An early take
// journals nothing: it sends, applies or holds, and merges.
func (g *Group) takeEarly(syncWrites bool) error {
	for g.earlyTakeAllowed(syncWrites) && g.node.HasReady() {
		taken := g.takeReady()
		// Raft hands out only stable entries, so these are published.
		if err := g.applyAtTake(taken); err != nil {
			g.releaseCharges(taken.bounded, taken.inbound)
			return err
		}
		if taken.append == nil && taken.apply == nil && len(taken.snapshots) == 0 {
			g.releaseCharges(taken.bounded, taken.inbound)
			continue
		}
		if g.parked == nil {
			g.parked = &appendJob{leaderTerm: g.appending.leaderTerm}
		}
		batch := g.parked
		if err := mergeStorageAppend(batch, taken.append); err != nil {
			g.releaseCharges(taken.bounded, taken.inbound)
			return err
		}
		batch.apply = taken.apply
		batch.snapshots = append(batch.snapshots, taken.snapshots...)
		batch.mustSync = batch.mustSync || taken.mustSync
		batch.bounded += taken.bounded
		batch.inbound += taken.inbound
		batch.bufferedOps += taken.bufferedOps
		batch.bufferedBytes += taken.bufferedBytes
	}
	return nil
}

// earlyTakeAllowed decides from state known before Ready(): a taken Ready
// cannot be handed back. A data-shard leader that has led one term since the
// job in flight was taken changes only its commit in HardState, never
// restores a snapshot and never truncates its log.
func (g *Group) earlyTakeAllowed(syncWrites bool) bool {
	job := g.appending
	if !g.cfg.DeferJournalCommit || syncWrites || g.exclusiveWaiters != 0 || g.terminal != nil ||
		g.soleVoter() || job.leaderTerm == 0 || job.apply != nil || job.ticks >= earlyTakeTicks ||
		(g.parked != nil && g.parked.apply != nil) {
		return false
	}
	status := g.node.BasicStatus()
	return status.RaftState == raft.StateLeader && status.GetTerm() == job.leaderTerm
}

// mergeStorageAppend folds a later Ready's storage append into the batch, so
// the journal sees the records one Ready taken now would hold.
func mergeStorageAppend(batch *appendJob, next *pb.Message) error {
	if next == nil {
		return nil
	}
	if !raft.IsEmptySnap(next.GetSnapshot()) {
		return errors.New("raft snapshot in an early ready")
	}
	if batch.append == nil {
		batch.append = next
		return nil
	}
	merged := batch.append
	if entries := merged.GetEntries(); len(entries) != 0 && len(next.GetEntries()) != 0 &&
		next.GetEntries()[0].GetIndex() != entries[len(entries)-1].GetIndex()+1 {
		return errors.New("raft entries in an early ready do not extend the parked batch")
	}
	// Clipped: Raft owns the arrays behind a Ready's slices.
	merged.Entries = append(slices.Clip(merged.Entries), next.GetEntries()...)
	if next.Term != nil {
		merged.Term, merged.Vote, merged.Commit = next.Term, next.Vote, next.Commit
	}
	merged.Responses = append(slices.Clip(merged.Responses), next.GetResponses()...)
	return nil
}

// raiseParkedCommit lifts a parked HardState's commit to the floor and the
// journaled commit, which can pass it between its take and its planning. The
// floor covers only published entries, and commit is monotonic.
func (g *Group) raiseParkedCommit(batch *appendJob) {
	if hard := batch.append; hard != nil && hard.Term != nil {
		hard.Commit = new(max(hard.GetCommit(), g.store.pendingCommit, g.store.state.hard.GetCommit()))
	}
}

// deferrableResponses reports whether a commit-only update may skip its write.
// A Ready taken now with responses waits for a write. A parked batch with no
// entries holds only responses to entries its predecessor already published,
// so those addressed to this node need no write of their own.
func (g *Group) deferrableResponses(append *pb.Message, batch bool) bool {
	if !batch {
		return len(append.GetResponses()) == 0
	}
	return !slices.ContainsFunc(append.GetResponses(), func(response *pb.Message) bool { return response.GetTo() != g.cfg.ID })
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

// runSubmitter hands each job to the journal in the order flush planned it.
// It never waits for durability, so the next job's sync can start while the
// one before it is in flight.
func (g *Group) runSubmitter(jobs <-chan *appendJob, completions chan<- *appendJob) {
	defer close(completions)
	for {
		select {
		case <-g.done:
			return
		case <-g.storeFailed:
			g.mu.Lock()
			g.stopped()
			g.mu.Unlock()
			return
		case job := <-jobs:
			job.submitted, job.submitErr = g.store.submitReady(&job.write, &job.delta)
			completions <- job
		}
	}
}

// runCompleter awaits each submitted job in submit order and publishes it.
// No later write publishes over a failed one: a failed sync or write fails the
// writer and every write behind it, and a pipelined submit cannot fail alone.
// Admission bounds each Ready below the writer's capacity, a snapshot replaces
// the log and is never pipelined, and a closing writer refuses every later
// submit too.
func (g *Group) runCompleter(completions <-chan *appendJob) {
	for job := range completions {
		err := job.submitErr
		if err == nil {
			err = g.store.awaitReady(&job.submitted)
		}
		_ = g.finishAppend(job, job.delta, err)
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
	if job != g.appending {
		failure := errors.New("journal appends completed out of submit order")
		g.stop(failure)
		return failure
	}
	tracePublished(job)
	g.busyPassed()
	g.appending = nil
	if len(g.trailing) != 0 {
		g.appending = g.trailing[0]
		g.trailing = slices.Delete(g.trailing, 0, 1)
	}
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
		// A stopped group skips publication but keeps each durable write,
		// in order, for the next owner of the journal.
		g.store.publishStaged()
		return g.terminal
	}
	if err := g.finishReady(job, delta, g.exclusiveWaiters > 0); err != nil {
		g.stop(err)
		return err
	}
	g.traceRepliesSent(job)
	// Complete the Ready work already admitted behind this write. An
	// exclusive waiter closed ordinary admission and needs a fully idle
	// writer before changing the visible log range.
	return g.drive(g.exclusiveWaiters > 0)
}

func (g *Group) finishReady(job *appendJob, delta journalGroupDelta, syncWrites bool) error {
	if err := g.stopped(); err != nil {
		// This check can be the one that finds the journal failed, behind
		// a write it had made durable. An append in flight after that
		// write was planned on it, so it is published like that one.
		g.store.publishStaged()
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
			g.traceStepped(response)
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
