// Package clusterraft runs independent, durable Raft groups.
package clusterraft

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/stagetrace"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

var (
	ErrStopped           = errors.New("raft group stopped")
	ErrNotLeader         = errors.New("not the raft leader")
	ErrLeadershipLost    = errors.New("raft proposal outcome unknown")
	ErrLearnerNotReady   = errors.New("learner has not caught up")
	ErrInvalidMembership = errors.New("invalid membership change")
	ErrConfChangePending = errors.New("membership change already pending")
	ErrTooLarge          = errors.New("raft command exceeds size limit")
	// ErrBusy identifies a proposal rejected before entering the Raft log.
	ErrBusy = errors.New("raft could not accept proposal")
	// ErrNotProposed identifies a proposal refused before it entered the Raft
	// log because the group had stopped or the caller's context had ended.
	ErrNotProposed = errors.New("raft proposal refused before the log")
)

// Methods on Machine execute serially in Raft log order. Returned byte slices
// belong to the caller; inputs remain immutable.
type Machine interface {
	Apply([]byte) []byte
	Snapshot() ([]byte, error)
	Restore([]byte) error
}

// A committed machine always applies the command. Only response materialization
// is optional. Errors indicate a local failure applying the committed entry.
type committedMachine interface {
	ApplyCommitted(data []byte, wantReply bool) ([]byte, error)
}

// A journaled machine may retain the bounded command source for the life of
// its Group. The append-only journal retains its bytes through checkpoints.
// Consumers must verify the integrity of bytes they read later.
type journaledMachine interface {
	ApplyJournaled(data []byte, wantReply bool, source io.ReaderAt) ([]byte, error)
}

type Config struct {
	ID, GroupID uint64
	Dir         string
	Peers       []uint64
	Machine     Machine
	// DeferJournalCommit allows independent commit progress to wait for a
	// later durability fence. Only use it for journal-backed data shards.
	// It also lets committed, locally durable entries apply and answer before
	// the record of their commit is journaled; that record follows in the next
	// append, and is journaled before any checkpoint and at close.
	DeferJournalCommit bool
	// ProcessDurability permits kernel-write completion for this data group when
	// its journal owner is in isolated process mode. Catalog groups leave it off.
	ProcessDurability bool
	// BackgroundJournalCheckpoints stages routine snapshots outside the Group
	// lock. Only use it for journal-backed data shards.
	BackgroundJournalCheckpoints bool
	AssignmentReplicaBodies      bool
	// RefSnapshotTransfer makes Raft's Snapshot() return a small token instead
	// of the blob. It only applies to a machine that snapshots body references.
	RefSnapshotTransfer bool
	// GatherProposal may assign an idle-writer wait to selected commands.
	// Later proposals and Raft inputs can flush the accepted command early.
	GatherProposal func([]byte) time.Duration
	// PeerPressure reports whether any other voter of this group is pressured
	// and the smallest room those voters have left for bounded growth, with
	// PeerBoundedSlack already taken off and the rest split among the leader
	// nodes. With no pressured peer it must return (false, math.MaxInt64)
	// after one atomic load. PeerDebit, set with it, grants a bounded command
	// of n bytes only if every pressured voter has n of that room, and charges
	// it to them.
	PeerPressure func() (pressured bool, minRoom int64)
	PeerDebit    func(n, slack int64) bool
	// Send enqueues a message and returns promptly. The transport owns its
	// message and reports the eventual transport outcome of every snapshot.
	Send                                          func(*pb.Message) error
	TickInterval                                  time.Duration
	SnapshotEntries, SnapshotBytes, MaxEntryBytes uint64
	MaxPending                                    int
	Logger                                        raft.Logger
}

type Progress struct {
	Match, Next  uint64
	RecentActive bool
}

type Status struct {
	ID, GroupID, Leader, Term, Applied, Commit, ConfigIndex uint64
	Voters, Learners                                        []uint64
	Progress                                                map[uint64]Progress
}

// heartbeatTick is the leader's heartbeat interval in ticks.
const heartbeatTick = 2

type key [clusterproposal.PrefixBytes]byte
type response struct {
	body []byte
	err  error
	// encode and finish are set only by handOffCapturedReply. The receiver
	// materializes the reply off Group.mu and calls finish exactly once.
	encode func() ([]byte, error)
	finish func()
}

type configProposal struct {
	id    key
	index uint64
}

type Group struct {
	mu                                            sync.Mutex
	cfg                                           Config
	store                                         *journalGroupStore
	storeFailed                                   <-chan struct{}
	node                                          *raft.RawNode
	conf                                          *pb.ConfState
	voters                                        atomic.Pointer[[]uint64] // voters of conf, sorted; replaced on each conf change
	applied, configIndex, snapshotIndex, logBytes uint64
	appliedLogBytes                               uint64
	pending                                       map[key]chan response
	reads                                         map[key]*raftRead
	readFence                                     readFence
	readTerm                                      uint64
	retiredRead                                   *key
	appliedWait                                   *appliedWaitSignal
	appliedWaiters                                int
	configuration                                 configProposal
	terminal                                      error
	terminalCause                                 error
	done                                          chan struct{}
	ticks                                         sync.WaitGroup
	writer                                        sync.WaitGroup
	checkpointWorkers                             sync.WaitGroup
	replyWorkers                                  sync.WaitGroup
	routineCheckpoint                             *routineJournalCheckpoint
	pressureCheckpoint                            bool
	lastPressureCheckpoint                        time.Time
	followers                                     map[uint64]followerWatch // leader only; under mu
	tickCount                                     uint64                   // ticks taken; under mu
	heard                                         map[uint64]uint64        // the tick each peer was last stepped from; under mu
	checkpointReleaseMark                         uint64
	holdMu                                        sync.Mutex
	holds                                         map[*checkpointHold]struct{}
	skipConfigCheckpoint                          func() bool // Test seam.
	abandonHook                                   func()      // Test seam: runs before abandon takes mu.
	class                                         func([]byte) clusterproposal.Class
	boundedQueued                                 int64 // charged, submitted, not yet in a taken Ready; under mu
	inboundQueued                                 int64 // peer appends' charges, held like boundedQueued; under mu
	staleSnapDrops                                atomic.Int64
	appendJobs                                    chan *appendJob // cap: the appends a group keeps in flight
	appending                                     *appendJob      // the oldest job in flight
	trailing                                      []*appendJob    // jobs in flight behind appending, in submit order; under mu
	parked                                        *appendJob      // accepted storage work behind appending, unplanned; under mu
	checkpointDrain                               bool            // a synchronous checkpoint waits for the jobs in flight; under mu
	proposalGather                                *time.Timer
	gatheredProposal                              []byte
	proposedAt                                    []time.Time  // commands RawNode accepted, not yet in a taken Ready; under mu
	traced                                        []groupTrace // sampled entries the group follows; under mu
	bufferedOps                                   int
	bufferedBytes                                 uint64
	maxReadyInputBytes                            uint64
	maxBufferedBytes                              uint64
	exclusiveWaiters                              int
	busyDone                                      chan struct{} // see BusyDone
	closeOnce                                     sync.Once
	closeErr                                      error
}

// Open owns one segmented journal for a single group. Multi-group nodes open
// one NodeJournal and share it across their groups instead.
func Open(config Config) (*Group, error) {
	if config.Dir == "" {
		return nil, errors.New("raft group requires storage")
	}
	if _, err := os.Lstat(filepath.Join(config.Dir, "raft.db")); err == nil {
		return nil, errors.New("legacy raft.db storage requires a fresh directory")
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	journal, err := OpenNodeJournal(config.Dir, true)
	if err != nil {
		return nil, err
	}
	group, err := journal.OpenGroup(config)
	if err != nil {
		_ = journal.Close()
		return nil, err
	}
	group.store.closeOwner = true
	return group, nil
}

func (n *journalGroupNode) openValidatedGroup(config Config) (_ *Group, err error) {
	if !ValidMemberID(config.ID) || config.GroupID == 0 || config.Dir == "" || config.Machine == nil {
		return nil, errors.New("raft group requires identity, storage and machine")
	}
	if err := validatePeers(&config); err != nil {
		return nil, err
	}
	if config.Send == nil {
		config.Send = func(*pb.Message) error { return errors.New("raft transport closed") }
	}
	if config.TickInterval == 0 {
		config.TickInterval = 100 * time.Millisecond
	}
	if config.SnapshotEntries == 0 {
		config.SnapshotEntries = 1024
	}
	if config.SnapshotBytes == 0 {
		config.SnapshotBytes = defaultSnapshotBytes
	}
	if config.MaxEntryBytes == 0 {
		config.MaxEntryBytes = 16 << 20
	}
	if config.MaxEntryBytes < uint64(len(key{})) || config.MaxEntryBytes > 128<<20 {
		return nil, ErrTooLarge
	}
	if config.MaxPending == 0 {
		config.MaxPending = 1024
	}
	if config.MaxPending < 1 {
		return nil, errors.New("raft pending limit must be positive")
	}
	store, snapshot, err := n.openStore(config)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			if machine, ok := config.Machine.(interface{ ReleaseJournalSources() }); ok {
				machine.ReleaseJournalSources()
			}
			_ = store.close()
		}
	}()
	maxUncommittedBytes := min(4*config.MaxEntryBytes, journalReadyInputBytes)
	maxReadyInputBytes := journalReadyInputLimit(store.node.writer.limits.pendingBytes)
	g := &Group{
		cfg: config, store: store, storeFailed: store.failureSignal(), conf: &pb.ConfState{},
		pending: make(map[key]chan response), done: make(chan struct{}),
		maxReadyInputBytes: maxReadyInputBytes, maxBufferedBytes: min(maxUncommittedBytes, maxReadyInputBytes),
	}
	defer g.stopOnStoreReadError(&err)
	if machine, ok := config.Machine.(interface {
		JournalClass([]byte) clusterproposal.Class
	}); ok {
		g.class = machine.JournalClass
	}
	store.configIndex = func() uint64 { return g.configIndex }
	if !raft.IsEmptySnap(snapshot) {
		if err := g.restore(snapshot); err != nil {
			return nil, err
		}
	}
	// DisableProposalForwarding: RawNode clones a proposal only when a leader
	// appends it; a follower would forward the caller's bytes uncloned in
	// r.msgs past Propose's return, and ProposeOwned's caller recycles them
	// then (TestFollowerDropsProposalsInsteadOfForwarding).
	g.node, err = raft.NewRawNode(&raft.Config{
		ID: config.ID, Storage: g.store, Applied: g.applied, ElectionTick: electionTick, HeartbeatTick: heartbeatTick,
		PreVote: true, CheckQuorum: true, DisableProposalForwarding: true, AsyncStorageWrites: true,
		MaxSizePerMsg: raftAppendMessageBytes, MaxInflightMsgs: raftInflightMessages, MaxInflightBytes: 4 * config.MaxEntryBytes,
		MaxUncommittedEntriesSize: maxUncommittedBytes, Logger: config.Logger,
	})
	if err != nil {
		return nil, err
	}
	if err := g.flush(true); err != nil {
		return nil, err
	}
	// No peer can outvote a sole voter, so a group that runs its own election
	// clock leads now instead of waiting out a randomized election timeout of
	// one to two seconds. Without a clock (TickInterval < 0) its driver
	// decides when to campaign.
	if config.TickInterval > 0 && g.soleVoter() {
		if err := g.node.Campaign(); err != nil {
			return nil, err
		}
		if err := g.flush(true); err != nil {
			return nil, err
		}
	}
	if err := g.stopped(); err != nil {
		return nil, err
	}
	depth := g.store.node.writer.syncDepth()
	g.appendJobs = make(chan *appendJob, depth)
	completions := make(chan *appendJob, depth)
	g.writer.Go(func() { g.runSubmitter(g.appendJobs, completions) })
	g.writer.Go(func() { g.runCompleter(completions) })
	if config.TickInterval > 0 {
		g.ticks.Go(g.runTicks)
	}
	return g, nil
}

// ValidMemberID reports whether id is available for a network Raft peer.
func ValidMemberID(id uint64) bool {
	return id != 0 && !raft.IsLocalMsgTarget(id)
}

func (g *Group) runTicks() {
	ticker := time.NewTicker(g.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-g.done:
			return
		case <-ticker.C:
			_ = g.Tick(context.Background())
		}
	}
}

// setConf installs a new configuration and publishes its voters (both halves
// of a joint configuration, learners excluded) for lock-free readers.
func (g *Group) setConf(conf *pb.ConfState) {
	g.conf = conf
	voters := slices.Concat(conf.GetVoters(), conf.GetVotersOutgoing())
	slices.Sort(voters)
	voters = slices.Compact(voters)
	g.voters.Store(&voters)
}

// Voters returns the group's current voters, sorted. The slice is shared and
// must not be modified. It never takes g.mu.
func (g *Group) Voters() []uint64 {
	if voters := g.voters.Load(); voters != nil {
		return *voters
	}
	return nil
}

func (g *Group) restore(snapshot *pb.Snapshot) error {
	confIndex, err := g.restoreSnapshot(snapshot)
	if err != nil {
		return err
	}
	meta := snapshot.GetMetadata()
	g.applied = meta.GetIndex()
	g.snapshotIndex = g.applied
	g.configIndex = confIndex
	g.setConf(meta.GetConfState())
	g.logBytes, g.appliedLogBytes = 0, 0
	g.discardObsoleteRoutineCheckpoint()
	return nil
}

func (g *Group) apply(entry *pb.Entry) error {
	if entry.GetIndex() != g.applied+1 {
		return errors.New("committed Raft log has an apply gap")
	}
	typ := entry.GetType()
	if typ == pb.EntryConfChange || typ == pb.EntryConfChangeV2 {
		if err := g.store.syncCommit(); err != nil {
			return err
		}
	}
	switch typ {
	case pb.EntryNormal:
		data := entry.GetData()
		if len(data) > 0 {
			if len(data) < len(key{}) {
				return errors.New("invalid committed Raft command")
			}
			if err := g.applyCommand(entry); err != nil {
				return err
			}
		}
	case pb.EntryConfChange:
		change := &pb.ConfChange{}
		if err := proto.Unmarshal(entry.GetData(), change); err != nil {
			return err
		}
		g.setConf(g.node.ApplyConfChange(change))
		g.configIndex = entry.GetIndex()
		g.complete(change.GetContext(), nil)
	case pb.EntryConfChangeV2:
		change := &pb.ConfChangeV2{}
		if err := proto.Unmarshal(entry.GetData(), change); err != nil {
			return err
		}
		g.setConf(g.node.ApplyConfChange(change))
		g.configIndex = entry.GetIndex()
		g.complete(change.GetContext(), nil)
	default:
		return errors.New("unknown committed Raft entry type")
	}
	g.applied = entry.GetIndex()
	if g.cfg.BackgroundJournalCheckpoints {
		g.appliedLogBytes += uint64(proto.Size(entry))
	}
	if config := g.configuration; config.index == g.applied {
		// Raft can turn a configuration proposal into an empty normal
		// entry while an earlier configuration is still unapplied.
		// An actual configuration entry already completed its waiter.
		if waiting := g.pending[config.id]; waiting != nil {
			delete(g.pending, config.id)
			waiting <- response{err: ErrConfChangePending}
		}
		g.configuration = configProposal{}
	}
	return nil
}

func (g *Group) applyCommand(entry *pb.Entry) error {
	data := entry.GetData()
	id, command := data[:len(key{})], data[len(key{}):]
	wantReply := g.pending[key(id)] != nil
	var reply []byte
	var err error
	machine, journaled := g.cfg.Machine.(journaledMachine)
	if journaled {
		journal := g.store
		section, sourceErr := journal.commandSource(entry)
		if sourceErr != nil {
			return sourceErr
		}
		section = g.immutableCommandSource(section, cap(data))
		var source io.ReaderAt = section
		if g.cfg.AssignmentReplicaBodies {
			source = &assignmentJournalSource{journalCommandReader: section, index: entry.GetIndex(), term: entry.GetTerm()}
		}
		source, releaseChecksums := g.appendBodyChecksumSource(source, entry)
		defer releaseChecksums()
		if captured, ok := machine.(deferredJournalReplyMachine); ok {
			var encode func() ([]byte, error)
			reply, encode, err = captured.ApplyJournaledReply(command, wantReply, source)
			if err == nil && encode != nil && wantReply {
				g.traceApplied(entry.GetIndex())
				return g.handOffCapturedReply(key(id), encode)
			}
		} else {
			reply, err = machine.ApplyJournaled(command, wantReply, source)
		}
	} else if machine, ok := g.cfg.Machine.(committedMachine); ok {
		reply, err = machine.ApplyCommitted(command, wantReply)
	} else {
		reply = g.cfg.Machine.Apply(command)
	}
	if err == nil && wantReply {
		g.traceApplied(entry.GetIndex())
		g.complete(id, reply)
	}
	return err
}

func (g *Group) complete(data, body []byte) {
	if len(data) != len(key{}) {
		return
	}
	id := key(data)
	if waiting := g.pending[id]; waiting != nil {
		delete(g.pending, id)
		waiting <- response{body: body}
	}
}

func (g *Group) failPending(err error) {
	g.configuration = configProposal{}
	for id, waiting := range g.pending {
		delete(g.pending, id)
		waiting <- response{err: err}
	}
}

func (g *Group) checkpoint() error {
	if g.applied == g.snapshotIndex {
		return nil
	}
	// Read before capture, so a release that races the capture re-arms the
	// pressure trigger instead of being lost.
	mark := g.groupSpanReleases()
	if machine, ok := g.cfg.Machine.(RefSnapshotMachine); ok {
		if err := g.refCheckpoint(machine); err != nil {
			return err
		}
		g.checkpointReleaseMark = mark
		return nil
	}
	data, err := g.checkpointData()
	if err != nil {
		return err
	}
	if err := g.store.checkpoint(g.applied, g.conf, data); err != nil {
		return err
	}
	g.recordCheckpoint(g.applied)
	g.checkpointReleaseMark = mark
	return nil
}

func (g *Group) checkpointData() ([]byte, error) {
	var data []byte
	var err error
	if machine, ok := g.cfg.Machine.(interface {
		AppendSnapshot([]byte) ([]byte, error)
	}); ok {
		data, err = machine.AppendSnapshot(encodeSnapshot(g.configIndex, nil))
	} else {
		data, err = g.cfg.Machine.Snapshot()
		if err == nil {
			data = encodeSnapshot(g.configIndex, data)
		}
	}
	return data, err
}

func (g *Group) recordCheckpoint(index uint64) {
	g.snapshotIndex = index
	g.logBytes, g.appliedLogBytes = 0, 0
	g.logBytes, g.appliedLogBytes = g.store.remainingLogBytes(g.applied)
	g.discardObsoleteRoutineCheckpoint()
}

func (g *Group) stop(err error) {
	if g.terminal == nil {
		g.terminalCause = err
		g.terminal = errors.Join(ErrStopped, err)
		close(g.done)
		g.takeGatheredProposal()
		g.releaseCharges(g.boundedQueued, g.inboundQueued)
		g.boundedQueued, g.inboundQueued = 0, 0
		for _, job := range append([]*appendJob{g.appending}, g.trailing...) {
			if job != nil {
				g.releaseCharges(job.bounded, job.inbound)
				job.bounded, job.inbound = 0, 0
			}
		}
		if g.parked != nil {
			// Nothing was acknowledged for a batch that was never written.
			g.releaseCharges(g.parked.bounded, g.parked.inbound)
			g.parked = nil
		}
		if work := g.routineCheckpoint; work != nil && work.ref.name != "" {
			g.releaseRoutineCheckpoint(true)
		}
		unknown := errors.Join(ErrLeadershipLost, err)
		g.failPending(unknown)
		g.failReads(unknown)
	}
}

// stopped also observes writer failure while holding the group lock. This
// closes the gap before an idle Group's worker consumes the failure signal.
func (g *Group) stopped() error {
	if g.terminal == nil && g.storeFailed != nil {
		select {
		case <-g.storeFailed:
			g.stop(g.store.failureCause())
		default:
		}
	}
	return g.terminal
}

func (g *Group) stopOnStoreReadError(err *error) {
	if fault := recover(); fault != nil {
		readErr, ok := fault.(*raftStoreReadError)
		if !ok {
			panic(fault)
		}
		g.stop(readErr)
		*err = g.terminal
	}
}

func (g *Group) drive(syncWrites bool) error {
	g.flushGatheredProposal()
	for {
		if err := g.flush(syncWrites); err != nil {
			g.stop(err)
			return err
		}
		if err := g.stopped(); err != nil {
			return err
		}
		status := g.node.BasicStatus()
		if err := g.applyAhead(status); err != nil {
			g.stop(err)
			return err
		}
		if status.RaftState != raft.StateLeader {
			g.failPending(ErrLeadershipLost)
		}
		if g.finishReads(status) {
			continue
		}
		g.notifyAppliedWaiters(status)
		return nil
	}
}

func (g *Group) change(ctx context.Context, fn func() error) error {
	return g.changeWithStorage(ctx, 0, false, fn)
}

func (g *Group) changeWithStorage(ctx context.Context, inputBytes uint64, syncWrites bool, fn func() error) error {
	return g.changeAndDrive(ctx, inputBytes, syncWrites, false, fn)
}

func (g *Group) changeAndDrive(ctx context.Context, inputBytes uint64, syncWrites, ordinaryProposal bool, fn func() error) (err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	defer g.stopOnStoreReadError(&err)
	if g.gatheredProposal != nil &&
		(!ordinaryProposal || journalProposalInputBytes(uint64(len(g.gatheredProposal)))+inputBytes > g.maxReadyInputBytes) {
		// Preserve proposal order across other Raft inputs. A second proposal
		// can join the gathered one only if both fit the next journal record.
		if err := g.drive(false); err != nil {
			return err
		}
	}
	if syncWrites && g.appending != nil && g.terminal == nil {
		if err := g.waitForWriter(ctx); err != nil {
			return err
		}
	}
	if err := g.stopped(); err != nil {
		return errors.Join(ErrNotProposed, err)
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(ErrNotProposed, err)
	}
	if !syncWrites && g.exclusiveWaiters > 0 {
		return ErrBusy
	}
	if g.appending != nil {
		// Bound inputs RawNode or the parked batch can hold while the current
		// write is stalled, so the next job fits one journal record.
		ops, bytes := g.bufferedOps, g.bufferedBytes
		if g.parked != nil {
			ops, bytes = ops+g.parked.bufferedOps, bytes+g.parked.bufferedBytes
		}
		if ops >= min(1024, g.cfg.MaxPending) || inputBytes > g.maxBufferedBytes-bytes {
			return ErrBusy
		}
		g.bufferedOps++
		g.bufferedBytes += inputBytes
	}
	if err := fn(); err != nil {
		return err
	}
	if ordinaryProposal && g.gatheredProposal != nil {
		return nil
	}
	return g.drive(syncWrites)
}

// waitForWriter reserves admission for a snapshot or other exclusive change.
// It releases the group lock while waiting and reacquires it before returning.
func (g *Group) waitForWriter(ctx context.Context) error {
	g.exclusiveWaiters++
	defer func() {
		g.exclusiveWaiters--
		g.busyPassed()
	}()
	for g.appending != nil && g.terminal == nil {
		done := g.appending.done
		g.mu.Unlock()
		select {
		case <-done:
		case <-g.done:
		case <-ctx.Done():
		}
		g.mu.Lock()
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

// BusyDone returns a channel that is closed when what made Step answer
// ErrBusy may have passed: the journal write in flight finished, or a change
// that waited for the writer alone was let in. It returns nil when neither is
// pending, so a caller that saw ErrBusy and finds nil here retries at once:
// the write ended in between.
func (g *Group) BusyDone() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.appending == nil && g.exclusiveWaiters == 0 {
		return nil
	}
	if g.busyDone == nil {
		g.busyDone = make(chan struct{})
	}
	return g.busyDone
}

// busyPassed runs under g.mu.
func (g *Group) busyPassed() {
	if g.busyDone != nil {
		close(g.busyDone)
		g.busyDone = nil
	}
}

func (g *Group) Campaign(ctx context.Context) error {
	return g.changeWithStorage(ctx, 0, true, g.node.Campaign)
}
func (g *Group) Tick(ctx context.Context) error {
	return g.change(ctx, func() error {
		if g.appending != nil {
			g.appending.ticks++
		}
		g.tickCount++
		g.node.Tick()
		g.watchStalledFollowers(time.Now())
		if q := g.groupQuota(); q != nil && q.maintenanceDue(time.Now()) {
			g.store.node.kickPressureMaintenance()
			if g.pressureCheckpointDue(time.Now()) {
				g.pressureCheckpoint = true
			}
		}
		// An idle shard might have no Ready work of its own while other
		// shards rotate the journal files it references.
		if g.appending == nil && (g.journalCheckpointNeeded() || g.pressureCheckpoint) {
			if err := g.maintainCheckpoint(false); err != nil {
				g.stop(err)
				return err
			}
		}
		return nil
	})
}

func (g *Group) Step(ctx context.Context, message *pb.Message) error {
	if message == nil || message.GetTo() != g.cfg.ID || !ValidMemberID(message.GetFrom()) || message.GetFrom() == g.cfg.ID {
		return errors.New("invalid raft message endpoints")
	}
	if message.GetType() == pb.MsgReadIndex || message.GetType() == pb.MsgReadIndexResp {
		return errors.New("raft read index must be requested locally on the leader")
	}
	if err := g.checkInboundSnapshot(message); err != nil {
		return err
	}
	encodedSize := uint64(proto.Size(message))
	var charge int64
	if g.class != nil {
		var admitted bool
		if charge, admitted = g.admitPeerAppend(message, encodedSize); !admitted {
			return nil
		}
	}
	inputBytes, err := g.journalPeerInputBytes(message, encodedSize)
	if err != nil {
		g.releaseInbound(charge)
		return err
	}
	// A successful snapshot transport receipt still represents a durable
	// installation (or an already-applied snapshot). Other messages are
	// accepted for processing; Raft acknowledgements carry durability.
	// The append's charge goes to the group with its entries and is released
	// once the Ready holding them is written.
	var handedOver bool
	var replica *stagetrace.Trace
	if message.GetType() == pb.MsgApp && len(message.GetEntries()) != 0 {
		replica = stagetrace.NewReplica()
	}
	err = g.changeWithStorage(ctx, inputBytes, message.GetType() == pb.MsgSnap, func() error {
		err := g.node.Step(message)
		if errors.Is(err, raft.ErrStepPeerNotFound) {
			return nil
		}
		if err == nil {
			g.heardFrom(message.GetFrom())
			g.inboundQueued += charge
			handedOver = true
			if replica != nil {
				g.traceArrivedAppend(replica, message)
			}
			g.traceStepped(message)
		}
		return err
	})
	if !handedOver {
		g.releaseInbound(charge)
	}
	return err
}

func (g *Group) Propose(ctx context.Context, data []byte) ([]byte, error) {
	w, _, err := g.acceptData(ctx, data, true)
	if err != nil {
		return nil, err
	}
	return w.wait(ctx)
}

// ProposeAsync returns once data is in RawNode, without waiting for it to
// commit. An error means nothing was proposed, except that a failed drive after
// the entry was accepted returns a wait whose result is ErrLeadershipLost. wait
// must be called exactly once: it returns the apply reply, or on ctx expiry
// abandons the proposal and returns ErrLeadershipLost joined with ctx's error.
// It skips GatherProposal: a gathered command is not yet in RawNode, and the
// caller's window already batches.
func (g *Group) ProposeAsync(ctx context.Context, data []byte) (wait func(context.Context) ([]byte, error), err error) {
	w, accepted, err := g.acceptData(ctx, data, false)
	return w.asyncWait(accepted, err)
}

// acceptData runs Propose's admission and registers the entry, stopping at the
// point pending[id] is set. accepted reports that RawNode took the entry, even
// when err is a later drive failure.
func (g *Group) acceptData(ctx context.Context, data []byte, useGather bool) (proposalWaiter, bool, error) {
	var charge int64
	if g.class != nil {
		var err error
		if charge, err = g.admitUnderPressure(data, g.class); err != nil {
			return proposalWaiter{}, false, err
		}
	}
	inputBytes, err := g.proposalInputBytes(len(data))
	if err != nil {
		g.releaseBounded(charge)
		return proposalWaiter{}, false, err
	}
	var gather time.Duration
	if useGather && g.cfg.GatherProposal != nil {
		gather = g.cfg.GatherProposal(data)
	}
	// The closure runs under g.mu on this goroutine. Once the command is in
	// RawNode the group owns the charge and releases it after the append.
	var handedOver bool
	w, accepted, err := g.accept(ctx, inputBytes, false, func(id key) error {
		err := g.proposeOrdinary(newProposalCommand(id, data), gather)
		if err == nil && charge != 0 {
			g.boundedQueued += charge
			handedOver = true
		}
		return err
	})
	if !handedOver {
		g.releaseBounded(charge)
	}
	return w, accepted, err
}

func newProposalCommand(id key, data []byte) []byte {
	command := make([]byte, 0, len(id)+len(data))
	command = append(command, id[:]...)
	return append(command, data...)
}

// ProposeOwned consumes the final encoder allocation only after the same
// leader/pending/storage admission as Propose. It saves its full command copy;
// the leader's RawNode append makes the entry's immutable clone. It never
// gathers and a follower never forwards, so the taken command is in RawNode
// (cloned) before it returns and the caller may recycle the allocation once
// its routing operation ends.
func (g *Group) ProposeOwned(ctx context.Context, owned *clusterproposal.Submission) ([]byte, error) {
	w, err := g.acceptOwned(ctx, owned)
	if err != nil {
		return nil, err
	}
	return w.wait(ctx)
}

func (g *Group) acceptOwned(ctx context.Context, owned *clusterproposal.Submission) (proposalWaiter, error) {
	data := owned.Command()
	if data == nil {
		return proposalWaiter{}, clusterproposal.ErrConsumed
	}
	var charge int64
	if g.class != nil {
		var err error
		// An owned submission is always a publish.
		if charge, err = g.admitUnderPressure(data, nil); err != nil {
			return proposalWaiter{}, err
		}
	}
	inputBytes, err := g.proposalInputBytes(len(data))
	if err != nil {
		g.releaseBounded(charge)
		return proposalWaiter{}, err
	}
	var handedOver bool
	// gather is 0: a gathered taken command would wait outside RawNode,
	// uncloned, after this returns, and the caller recycles its pooled storage
	// then (TestOwnedProposalIsInRawNodeWhenAccepted). accept's leader check
	// and DisableProposalForwarding keep it off the uncloned follower path.
	w, _, err := g.accept(ctx, inputBytes, false, func(id key) error {
		var err error
		if !g.cfg.ProcessDurability || !g.store.node.writer.durability.processAllowed() {
			// Activation can fence the process owner after the routing check.
			command := newProposalCommand(id, data)
			owned.Discard()
			err = g.proposeOrdinary(command, 0)
		} else {
			var command []byte
			if command, err = owned.Take(id[:]); err == nil {
				err = g.proposeOrdinary(command, 0)
			}
		}
		if err == nil && charge != 0 {
			g.boundedQueued += charge
			handedOver = true
		}
		return err
	})
	if !handedOver {
		g.releaseBounded(charge)
	}
	return w, err
}

func (g *Group) propose(ctx context.Context, inputBytes uint64, configuration bool, submit func(key) error) ([]byte, error) {
	w, _, err := g.accept(ctx, inputBytes, configuration, submit)
	if err != nil {
		return nil, err
	}
	return w.wait(ctx)
}

// proposalWaiter is the reply slot of one accepted proposal.
type proposalWaiter struct {
	g      *Group
	id     key
	result chan response
}

// accept admits a proposal and returns once submit has put it in RawNode and
// pending[id] is registered. accepted reports that submit succeeded, so a
// non-nil err with accepted set is a drive failure after the entry was taken.
func (g *Group) accept(ctx context.Context, inputBytes uint64, configuration bool, submit func(key) error) (w proposalWaiter, accepted bool, err error) {
	w.g = g
	if _, err := rand.Read(w.id[:]); err != nil {
		return proposalWaiter{}, false, err
	}
	id := w.id
	w.result = make(chan response, 1)
	result := w.result
	err = g.changeAndDrive(ctx, inputBytes, configuration, !configuration, func() error {
		if g.node.BasicStatus().RaftState != raft.StateLeader {
			return ErrNotLeader
		}
		if len(g.pending) >= g.cfg.MaxPending {
			return ErrBusy
		}
		var configIndex uint64
		if configuration {
			if g.configuration.index != 0 {
				return ErrConfChangePending
			}
			// Configuration admission runs after the async writer has
			// drained, so this follows the durable last index.
			last, err := g.store.LastIndex()
			if err != nil {
				return err
			}
			configIndex = last + 1
		}
		if err := submit(id); err != nil {
			// RawNode returns ErrProposalDropped before appending an entry.
			// A caller can retry this rejection without replaying a command.
			if errors.Is(err, raft.ErrProposalDropped) {
				return errors.Join(ErrBusy, err)
			}
			return err
		}
		accepted = true
		g.pending[id] = result
		g.traceAccepted(ctx, id)
		if configuration {
			g.configuration = configProposal{id: id, index: configIndex}
		}
		return nil
	})
	if err != nil {
		// The submit can have registered pending[id] and handed off a reply
		// before a later step of the drive failed.
		w.abandon()
		return proposalWaiter{}, accepted, err
	}
	return w, true, nil
}

// abandon runs when the caller stops waiting. Every send happens under
// g.mu while pending[id] exists, so a reply handed off before the delete
// is already in the buffer, and its capture must still be finished.
func (w proposalWaiter) abandon() {
	if hook := w.g.abandonHook; hook != nil {
		hook()
	}
	w.g.mu.Lock()
	delete(w.g.pending, w.id)
	w.g.mu.Unlock()
	select {
	case got := <-w.result:
		if got.finish != nil {
			got.finish()
		}
	default:
	}
}

func (w proposalWaiter) wait(ctx context.Context) ([]byte, error) {
	select {
	case got := <-w.result:
		if got.encode != nil {
			return w.g.materializeCapturedReply(got)
		}
		return got.body, got.err
	case <-ctx.Done():
		w.abandon()
		return nil, errors.Join(ErrLeadershipLost, ctx.Err())
	}
}

// asyncWait turns an accept result into ProposeAsync's return values.
func (w proposalWaiter) asyncWait(accepted bool, err error) (func(context.Context) ([]byte, error), error) {
	if err == nil {
		return w.wait, nil
	}
	if accepted {
		unknown := errors.Join(ErrLeadershipLost, err)
		return func(context.Context) ([]byte, error) { return nil, unknown }, nil
	}
	return nil, err
}

func (g *Group) ChangeMember(ctx context.Context, typ pb.ConfChangeType, id uint64) error {
	if !ValidMemberID(id) {
		return ErrInvalidMembership
	}
	_, err := g.propose(ctx, 0, true, func(request key) error {
		voter := slices.Contains(g.conf.GetVoters(), id)
		learner := slices.Contains(g.conf.GetLearners(), id)
		switch typ {
		case pb.ConfChangeAddLearnerNode:
			if learner || voter {
				return ErrInvalidMembership
			}
		case pb.ConfChangeAddNode:
			if !learner || !g.caughtUp(id) {
				return ErrLearnerNotReady
			}
		case pb.ConfChangeRemoveNode:
			if (!learner && !voter) || (voter && len(g.conf.GetVoters()) <= 1) {
				return ErrInvalidMembership
			}
		default:
			return ErrInvalidMembership
		}
		return g.node.ProposeConfChange(&pb.ConfChange{Type: typ.Enum(), NodeId: new(id), Context: request[:]})
	})
	return err
}
func (g *Group) AddLearner(ctx context.Context, id uint64) error {
	return g.ChangeMember(ctx, pb.ConfChangeAddLearnerNode, id)
}
func (g *Group) Promote(ctx context.Context, id uint64) error {
	return g.ChangeMember(ctx, pb.ConfChangeAddNode, id)
}
func (g *Group) Remove(ctx context.Context, id uint64) error {
	return g.ChangeMember(ctx, pb.ConfChangeRemoveNode, id)
}

// electionTick is the ticks in an election timeout.
const electionTick = 10

// caughtUpSlack is how many committed entries a learner may trail by and
// still be promoted.
const caughtUpSlack = 64

func (g *Group) caughtUp(id uint64) bool {
	status := g.node.BasicStatus()
	if status.RaftState != raft.StateLeader {
		return false
	}
	var result bool
	g.node.WithProgress(func(peer uint64, _ raft.ProgressType, progress tracker.Progress) {
		if peer == id {
			// A leader under continuous load commits a little ahead of any
			// follower, so exact equality is rarely observed.
			result = g.heardRecently(id) && progress.Match+caughtUpSlack >= status.GetCommit()
		}
	})
	return result
}

// heardFrom notes that a message from peer was just stepped.
func (g *Group) heardFrom(peer uint64) {
	if g.heard == nil {
		g.heard = make(map[uint64]uint64)
	}
	g.heard[peer] = g.tickCount
}

// heardRecently reports whether a message from peer was stepped within the
// last election timeout. RecentActive is no such test: CheckQuorum clears it
// at every election timeout, and a live peer sets it again only with its next
// response.
func (g *Group) heardRecently(peer uint64) bool {
	at, ok := g.heard[peer]
	return ok && g.tickCount-at <= electionTick
}
func (g *Group) CaughtUp(id uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stopped() == nil && g.caughtUp(id)
}

func (g *Group) TransferLeadership(ctx context.Context, id uint64) error {
	return g.changeWithStorage(ctx, 0, true, func() error {
		if g.node.BasicStatus().RaftState != raft.StateLeader {
			return ErrNotLeader
		}
		if !slices.Contains(g.conf.GetVoters(), id) {
			return ErrInvalidMembership
		}
		if id == g.cfg.ID {
			return nil
		}
		if !g.caughtUp(id) {
			return ErrLearnerNotReady
		}
		g.node.TransferLeader(id)
		return nil
	})
}
func (g *Group) ReportSnapshot(ctx context.Context, id uint64, success bool) error {
	return g.change(ctx, func() error {
		status := raft.SnapshotFailure
		if success {
			status = raft.SnapshotFinish
		}
		g.node.ReportSnapshot(id, status)
		return nil
	})
}
func (g *Group) ReportUnreachable(ctx context.Context, id uint64) error {
	return g.change(ctx, func() error { g.node.ReportUnreachable(id); return nil })
}

func (g *Group) Status() Status {
	g.mu.Lock()
	defer g.mu.Unlock()
	basic := g.node.BasicStatus()
	status := Status{
		ID: g.cfg.ID, GroupID: g.cfg.GroupID, Term: basic.GetTerm(), Applied: g.applied, Commit: basic.GetCommit(),
		ConfigIndex: g.configIndex, Voters: slices.Clone(g.conf.GetVoters()), Learners: slices.Clone(g.conf.GetLearners()),
	}
	slices.Sort(status.Voters)
	slices.Sort(status.Learners)
	if g.stopped() == nil {
		status.Leader = basic.Lead
		if basic.RaftState == raft.StateLeader {
			status.Progress = make(map[uint64]Progress)
			g.node.WithProgress(func(peer uint64, _ raft.ProgressType, p tracker.Progress) {
				status.Progress[peer] = Progress{Match: p.Match, Next: p.Next, RecentActive: p.RecentActive}
			})
		}
	}
	return status
}

func (g *Group) Leader() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped() != nil {
		return 0
	}
	return g.node.BasicStatus().Lead
}
func (g *Group) Done() <-chan struct{} { return g.done }
func (g *Group) Snapshot(ctx context.Context) error {
	return g.changeWithStorage(ctx, 0, true, func() error {
		if err := g.checkpoint(); err != nil {
			g.stop(err)
			return err
		}
		return nil
	})
}
func (g *Group) MachineSnapshot(ctx context.Context) ([]byte, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.stopped(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return g.cfg.Machine.Snapshot()
}
func (g *Group) Close() error {
	g.closeOnce.Do(func() {
		g.mu.Lock()
		if g.stopped() == nil {
			g.stop(nil)
		}
		g.mu.Unlock()
		g.ticks.Wait()
		g.writer.Wait()
		g.checkpointWorkers.Wait()
		g.replyWorkers.Wait()
		g.mu.Lock()
		if machine, ok := g.cfg.Machine.(interface{ ReleaseJournalSources() }); ok {
			machine.ReleaseJournalSources()
		}
		g.appending, g.trailing, g.appendJobs = nil, nil, nil
		if g.routineCheckpoint != nil {
			g.releaseRoutineCheckpoint(true)
		}
		g.closeErr = errors.Join(g.terminalCause, g.store.close())
		g.mu.Unlock()
	})
	return g.closeErr
}
