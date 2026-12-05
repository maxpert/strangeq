package clusterraft

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// The skip holds only when the commit is all that changes: a changed term or
// vote, an entry or a snapshot is written, whatever Raft reported for MustSync.
func TestJournalDeferCommitNeedsOnlyACommitChange(t *testing.T) {
	group, _, _ := openJournalCommitFollower(t)
	group.mu.Lock()
	defer group.mu.Unlock()
	store := group.store
	persisted := store.state.hard
	commit := persisted.GetCommit() + 1
	same := &pb.HardState{Term: new(persisted.GetTerm()), Vote: new(persisted.GetVote()), Commit: new(commit)}
	for name, ready := range map[string]raft.Ready{
		"term":  {HardState: &pb.HardState{Term: new(persisted.GetTerm() + 1), Vote: new(persisted.GetVote()), Commit: new(commit)}},
		"vote":  {HardState: &pb.HardState{Term: new(persisted.GetTerm()), Vote: new(persisted.GetVote() + 3), Commit: new(commit)}},
		"entry": {HardState: same, Entries: []*pb.Entry{journalCommitTestEntry(persisted.GetTerm(), commit+1, "body")}},
		"snapshot": {HardState: same, Snapshot: &pb.Snapshot{Metadata: &pb.SnapshotMetadata{
			Index: new(commit), Term: new(persisted.GetTerm()), ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		}}},
	} {
		require.False(t, ready.MustSync)
		require.False(t, store.deferCommit(readyWrite{ready: ready, hard: ready.HardState}), "a Ready with a changed %s must be journaled", name)
		require.Zero(t, store.pendingCommit)
	}
	require.True(t, store.deferCommit(readyWrite{ready: raft.Ready{HardState: same}, hard: same}))
	require.Equal(t, commit, store.pendingCommit)
}

// A commit-only Ready planned while a write is in flight is journaled: its
// responses may attest entries that write has not yet published.
func TestJournalDeferCommitRefusesWhileAWriteIsInFlight(t *testing.T) {
	group, _, _ := openJournalCommitFollower(t)
	group.mu.Lock()
	defer group.mu.Unlock()
	store := group.store
	persisted := store.state.hard
	same := &pb.HardState{Term: new(persisted.GetTerm()), Vote: new(persisted.GetVote()), Commit: new(persisted.GetCommit() + 1)}
	store.inFlight = 1
	defer func() { store.inFlight = 0 }()
	require.False(t, store.deferCommit(readyWrite{ready: raft.Ready{HardState: same}, hard: same}),
		"a commit-only Ready must be journaled while a write is in flight")
	require.Zero(t, store.pendingCommit)
}

// A leader takes Readys early while its own write is in flight. A batch that
// only raises the commit and answers a stale-term append to a peer resolves
// with no write, and its answer leaves only after the write it waited behind.
func TestJournalEarlyTakenCommitOnlyBatchAnswersPeerAfterInFlightWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cluster := newTestCluster(t)
	gate := &journalGroupSyncGate{started: make(chan struct{}, 1), release: make(chan struct{}, 1)}
	defer close(gate.release)
	leaderFile := &journalCommitFenceFile{gate: gate}
	leader := openJournalQuorumMember(t, cluster, openTestJournalGroupNode(t, t.TempDir(), func(file *os.File) journalFile {
		leaderFile.File, gate.File = file, file
		return leaderFile
	}), 1, []uint64{1, 2})
	follower := openJournalQuorumMember(t, cluster, openTestJournalGroupNode(t, t.TempDir(), nil), 2, []uint64{1, 2})
	require.NoError(t, leader.Campaign(ctx))
	cluster.drain()
	require.Equal(t, uint64(1), leader.Leader())
	term := leader.Status().Term
	index := leader.Status().Commit + 1

	first := startJournalCommitProposal(ctx, leader, "first")
	appendFirst := awaitJournalQuorumMessage(t, ctx, cluster.out, nil, func(message *pb.Message) bool {
		return message.GetFrom() == 1 && message.GetTo() == 2 && message.GetType() == pb.MsgApp &&
			len(message.GetEntries()) != 0 && message.GetEntries()[0].GetIndex() == index
	})
	require.NoError(t, waitTestLocalWrites(ctx, leader))
	require.NoError(t, follower.Step(ctx, appendFirst))
	ack := awaitJournalQuorumMessage(t, ctx, cluster.out, nil, func(message *pb.Message) bool {
		return message.GetFrom() == 2 && message.GetTo() == 1 && message.GetType() == pb.MsgAppResp && message.GetIndex() == index
	})

	gate.enabled.Store(true)
	_ = startJournalCommitProposal(ctx, leader, "second")
	select {
	case <-gate.started:
	case <-ctx.Done():
		t.Fatal("the second write did not reach its sync")
	}
	before := leaderFile.syncs.Load()
	require.NoError(t, leader.Step(ctx, ack))
	require.NoError(t, leader.Step(ctx, &pb.Message{
		Type: pb.MsgApp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(term - 1),
		Index: new(uint64(1)), LogTerm: new(uint64(1)),
	}))
	require.NoError(t, awaitTestReadResult(t, ctx, first).err, "the first entry commits and applies at the early take")
	requireNoQueuedMessage(t, cluster.out, "the batch answered a peer before the write in flight published", func(message *pb.Message) bool {
		return message.GetFrom() == 1 && message.GetTo() == 2 && message.GetType() == pb.MsgAppResp
	})
	func() {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		require.NotNil(t, leader.parked, "the commit and the stale append must wait in the parked batch")
	}()

	gate.enabled.Store(false)
	gate.release <- struct{}{}
	reply := awaitJournalQuorumMessage(t, ctx, cluster.out, nil, func(message *pb.Message) bool {
		return message.GetFrom() == 1 && message.GetTo() == 2 && message.GetType() == pb.MsgAppResp
	})
	require.Equal(t, term, reply.GetTerm())
	require.Equal(t, before+1, leaderFile.syncs.Load(), "the commit-only batch must not write after the write it waited for")
	leader.mu.Lock()
	defer leader.mu.Unlock()
	require.Equal(t, index, leader.store.pendingCommit)
}

// A follower that owes a commit grants its journaled vote again. The grant
// depends on nothing new, so it leaves with no write and the debt stays.
func TestJournalCommitProgressRepeatedVoteKeepsCommitDebtWithoutSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	group, file, sent := openJournalCommitFollower(t)
	gate := file.gate
	defer close(gate.release)
	vote := &pb.Message{
		Type: pb.MsgVote.Enum(), From: new(uint64(3)), To: new(uint64(2)), Term: new(uint64(2)),
		Index: new(uint64(1)), LogTerm: new(uint64(1)),
	}
	require.NoError(t, group.Step(ctx, vote))
	require.False(t, awaitJournalCommitResponse(t, ctx, sent).GetReject())
	require.NoError(t, group.Step(ctx, journalCommitTestAppend(3, 2, 1, 1, 1, journalCommitTestEntry(2, 2, "body"))))
	require.Equal(t, uint64(2), awaitJournalCommitResponse(t, ctx, sent).GetIndex())
	gate.enabled.Store(true)
	require.NoError(t, group.Step(ctx, journalCommitTestAppend(3, 2, 2, 2, 2)))
	require.Equal(t, uint64(2), awaitJournalCommitResponseWithoutFence(t, ctx, gate, sent).GetIndex())
	synced := file.syncs.Load()

	again := proto.CloneOf(vote)
	again.Index, again.LogTerm = new(uint64(2)), new(uint64(2))
	again.Context = []byte("CampaignTransfer") // raft's transfer context skips the leader lease
	require.NoError(t, group.Step(ctx, again))
	grant := awaitJournalCommitResponseWithoutFence(t, ctx, gate, sent)
	require.Equal(t, pb.MsgVoteResp, grant.GetType())
	require.False(t, grant.GetReject())
	require.Equal(t, synced, file.syncs.Load())
	group.mu.Lock()
	defer group.mu.Unlock()
	require.Equal(t, uint64(1), group.store.state.hard.GetCommit())
	require.Equal(t, uint64(2), group.store.pendingCommit, "the repeated grant must keep the commit debt")
}

// openJournalCommitDebtor returns a follower that holds entries 2 and 3 of
// term 2 durably and owes their commit: its journaled commit is 1.
func openJournalCommitDebtor(t *testing.T, ctx context.Context, third *pb.Entry, logger raft.Logger) (*Group, *journalCommitFenceFile, <-chan *pb.Message) {
	t.Helper()
	group, file, sent := openJournalCommitFollowerLogging(t, logger)
	require.NoError(t, group.Step(ctx, journalCommitTestAppend(1, 2, 1, 1, 1, journalCommitTestEntry(2, 2, "first"), third)))
	require.Equal(t, uint64(3), awaitJournalCommitResponse(t, ctx, sent).GetIndex())
	return group, file, sent
}

// A checkpoint journals the commit it owes first, so the image restarts with
// a commit at or past its snapshot.
func TestJournalCommitDebtCheckpointCrashRestartsAtOrPastSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	group, file, sent := openJournalCommitDebtor(t, ctx, journalCommitTestEntry(2, 3, "second"), nil)
	gate := file.gate
	defer close(gate.release)
	gate.enabled.Store(true)
	require.NoError(t, group.Step(ctx, journalCommitTestAppend(1, 2, 3, 2, 3)))
	require.Equal(t, uint64(3), awaitJournalCommitResponseWithoutFence(t, ctx, gate, sent).GetIndex())
	gate.enabled.Store(false)
	require.NoError(t, group.Snapshot(ctx))

	reopened := openJournalCommitCrashImage(t, group, file)
	first, err := reopened.store.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(4), first, "the checkpoint must cover the applied entries")
	require.GreaterOrEqual(t, reopened.Status().Commit, first-1)
	snapshot, err := reopened.MachineSnapshot(ctx)
	require.NoError(t, err)
	require.JSONEq(t, `["first", "second"]`, string(snapshot))
}

// A commit-only append that commits a configuration change still journals
// the commit before the change applies.
func TestJournalCommitDebtConfChangeJournalsCommitBeforeApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	change, err := proto.Marshal(&pb.ConfChange{Type: pb.ConfChangeAddLearnerNode.Enum(), NodeId: new(uint64(4))})
	require.NoError(t, err)
	logger := &journalConfLogger{Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)}}
	group, file, sent := openJournalCommitDebtor(t, ctx, &pb.Entry{
		Type: pb.EntryConfChange.Enum(), Term: new(uint64(2)), Index: new(uint64(3)), Data: change,
	}, logger)
	gate := file.gate
	defer close(gate.release)
	logger.switched.Store(false) // the bootstrap configuration switched at open
	gate.enabled.Store(true)
	stepped := make(chan error, 1)
	go func() { stepped <- group.Step(ctx, journalCommitTestAppend(1, 2, 3, 2, 3)) }()
	select {
	case <-gate.started:
	case err := <-stepped:
		t.Fatalf("the commit-only append finished without a sync: %v", err)
	case <-ctx.Done():
		t.Fatal("the commit-only append did not finish")
	}
	// Raft logs the switch when the change applies; the first sync precedes it.
	require.False(t, logger.switched.Load(), "the configuration change applied before its commit was journaled")
	gate.enabled.Store(false)
	gate.release <- struct{}{}
	require.NoError(t, <-stepped)
	require.True(t, logger.switched.Load())
	require.Equal(t, uint64(3), awaitJournalCommitResponse(t, ctx, sent).GetIndex())
	reopened := openJournalCommitCrashImage(t, group, file)
	require.Equal(t, uint64(3), reopened.Status().Commit)
	group.mu.Lock()
	defer group.mu.Unlock()
	require.Equal(t, uint64(3), group.store.state.hard.GetCommit())
	require.Equal(t, []uint64{4}, group.conf.GetLearners())
}

// A follower that owes a commit installs a snapshot past it. The install is
// journaled with its own commit, and the debt cannot drag the commit back.
func TestJournalCommitDebtSnapshotInstallCrashRestartsFromSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	group, file, sent := openJournalCommitDebtor(t, ctx, journalCommitTestEntry(2, 3, "second"), nil)
	gate := file.gate
	defer close(gate.release)
	gate.enabled.Store(true)
	require.NoError(t, group.Step(ctx, journalCommitTestAppend(1, 2, 3, 2, 3)))
	require.Equal(t, uint64(3), awaitJournalCommitResponseWithoutFence(t, ctx, gate, sent).GetIndex())
	gate.enabled.Store(false)

	machine, err := json.Marshal([]string{"first", "second", "third", "fourth"})
	require.NoError(t, err)
	require.NoError(t, group.Step(ctx, &pb.Message{
		Type: pb.MsgSnap.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(2)),
		Snapshot: &pb.Snapshot{Data: encodeSnapshot(1, machine), Metadata: &pb.SnapshotMetadata{
			Index: new(uint64(5)), Term: new(uint64(2)), ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		}},
	}))
	require.Equal(t, uint64(5), awaitJournalCommitResponse(t, ctx, sent).GetIndex())

	reopened := openJournalCommitCrashImage(t, group, file)
	hard, _, err := reopened.store.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(5), hard.GetCommit())
	first, err := reopened.store.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(6), first)
	require.Equal(t, uint64(5), reopened.Status().Applied)
	snapshot, err := reopened.MachineSnapshot(ctx)
	require.NoError(t, err)
	require.JSONEq(t, string(machine), string(snapshot))
}

// journalConfLogger records when Raft reports an applied configuration change.
type journalConfLogger struct {
	raft.Logger
	switched atomic.Bool
}

func (l *journalConfLogger) Infof(format string, v ...any) {
	if strings.Contains(format, "switched to configuration") {
		l.switched.Store(true)
	}
	l.Logger.Infof(format, v...)
}

// requireNoQueuedMessage drains the messages already sent and fails on one
// that matches.
func requireNoQueuedMessage(t *testing.T, out <-chan *pb.Message, why string, matches func(*pb.Message) bool) {
	t.Helper()
	for {
		select {
		case message := <-out:
			require.False(t, matches(message), why)
		default:
			return
		}
	}
}

func startJournalCommitProposal(ctx context.Context, group *Group, data string) <-chan response {
	result := make(chan response, 1)
	go func() {
		body, err := group.Propose(ctx, []byte(data))
		result <- response{body: body, err: err}
	}()
	return result
}
