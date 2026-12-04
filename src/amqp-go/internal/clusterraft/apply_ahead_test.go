package clusterraft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// applyAheadFile counts journal syncs (through the embedded fence file) and
// can hold every sync, so a test freezes a node's append in flight. Unlike
// journalGroupSyncGate it has no hand-off channel, so toggling it from a
// background goroutine cannot strand a sync.
//
// Its node can also die. A sync runs under the file's lock, so it has
// returned before crash or it fails: from crash on the synced size stands
// still and no sync succeeds, held or not, as for a process that is gone.
type applyAheadFile struct {
	*journalCommitFenceFile
	mu      sync.Mutex
	wake    *sync.Cond
	held    bool
	pass    int // syncs a hold still lets through, one each
	blocked int
	crashed bool
}

var errApplyAheadCrashed = errors.New("the node crashed")

func (f *applyAheadFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for f.held && f.pass == 0 && !f.crashed {
		f.blocked++
		f.wake.Wait()
		f.blocked--
	}
	if f.crashed {
		return errApplyAheadCrashed
	}
	if f.held {
		f.pass--
	}
	return f.journalCommitFenceFile.Sync()
}

func (f *applyAheadFile) crash() {
	f.mu.Lock()
	f.crashed = true
	f.mu.Unlock()
	f.wake.Broadcast()
}

func (f *applyAheadFile) hold() {
	f.mu.Lock()
	f.held = true
	f.mu.Unlock()
}

func (f *applyAheadFile) release() {
	f.mu.Lock()
	f.held = false
	f.mu.Unlock()
	f.wake.Broadcast()
}

// passOne lets exactly one held sync complete and waits until the next
// sync is held, so a test advances a node's journal one write at a time.
func (f *applyAheadFile) passOne(t *testing.T) {
	t.Helper()
	before := f.syncs.Load()
	f.mu.Lock()
	f.pass++
	f.mu.Unlock()
	f.wake.Broadcast()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.syncs.Load() > before && f.blocked > 0
	}, 5*time.Second, time.Millisecond, "the node never reached its next journal sync")
}

// heldFrameAppends reports whether the frame the held sync covers, the last
// one in the journal, appends entries. The caller holds f.mu with a sync held,
// so the writer adds nothing to the file meanwhile.
func (f *applyAheadFile) heldFrameAppends(t *testing.T) bool {
	t.Helper()
	info, err := f.Stat()
	require.NoError(t, err)
	appends := false
	_, err = scanJournal(f.File, info.Size(), -1, 1, func(batch []journalRecord) error {
		appends = false
		for _, record := range batch {
			delta, err := decodeJournalGroupOp(record)
			if err != nil {
				return err
			}
			appends = appends || len(delta.entries) != 0
		}
		return nil
	})
	require.NoError(t, err)
	return appends
}

func (f *applyAheadFile) waitBlocked(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.blocked > 0
	}, 5*time.Second, time.Millisecond, "the held node never reached its journal sync")
}

type applyAheadCluster struct {
	*testCluster
	files map[uint64]*applyAheadFile
	stash []*pb.Message
}

// openApplyAheadCluster builds a deferred-commit 3-voter cluster with a held
// sync per node and elects node 1. It never uses testCluster.deliver: that
// waits for local writes, which would drain and hide a held append.
func openApplyAheadCluster(t *testing.T, ctx context.Context, snapshotEntries uint64) *applyAheadCluster {
	t.Helper()
	c := &applyAheadCluster{testCluster: newTestCluster(t), files: make(map[uint64]*applyAheadFile)}
	for _, id := range []uint64{1, 2, 3} {
		file := &applyAheadFile{journalCommitFenceFile: &journalCommitFenceFile{}}
		file.wake = sync.NewCond(&file.mu)
		c.files[id] = file
		node := openTestJournalGroupNode(t, t.TempDir(), func(underlying *os.File) journalFile {
			file.File = underlying
			return file
		})
		c.groups[id] = openTestJournalGroup(t, node, Config{
			ID: id, GroupID: 11, Dir: filepath.Join(node.dir, "group-11"), Peers: []uint64{1, 2, 3},
			Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true, SnapshotEntries: snapshotEntries,
			Send: func(message *pb.Message) error { c.out <- message; return nil },
		})
	}
	// Registered after the groups, so it runs before their Close.
	t.Cleanup(func() {
		for _, file := range c.files {
			file.release()
		}
	})
	require.NoError(t, c.groups[1].Campaign(ctx))
	c.settle(ctx)
	require.Equal(t, uint64(1), c.groups[1].Leader())
	for id, group := range c.groups {
		require.Equal(t, group.Status().Commit, group.Status().Applied, "node %d", id)
	}
	return c
}

func (c *applyAheadCluster) step(message *pb.Message) {
	c.t.Helper()
	if group := c.groups[message.GetTo()]; group != nil {
		require.NoError(c.t, group.Step(context.Background(), message))
	}
}

// take returns the first message matching, stashing everything it skips.
func (c *applyAheadCluster) take(match func(*pb.Message) bool) *pb.Message {
	c.t.Helper()
	for i, message := range c.stash {
		if match(message) {
			c.stash = slices.Delete(c.stash, i, i+1)
			return message
		}
	}
	timeout := time.After(5 * time.Second)
	for {
		select {
		case message := <-c.out:
			if match(message) {
				return message
			}
			c.stash = append(c.stash, message)
		case <-timeout:
			c.t.Fatal("the expected Raft message was not emitted")
		}
	}
}

func (c *applyAheadCluster) idle() bool {
	for _, group := range c.groups {
		group.mu.Lock()
		busy := group.appending != nil
		group.mu.Unlock()
		if busy {
			return false
		}
	}
	return true
}

// settle delivers the stash and everything emitted until all writers are idle.
// No node may be held.
func (c *applyAheadCluster) settle(ctx context.Context) {
	c.t.Helper()
	for quiet := 0; quiet < 3; {
		require.NoError(c.t, ctx.Err())
		var message *pb.Message
		if len(c.stash) != 0 {
			message, c.stash = c.stash[0], c.stash[1:]
		} else {
			select {
			case message = <-c.out:
			case <-time.After(10 * time.Millisecond):
			}
		}
		switch {
		case message != nil:
			quiet = 0
			c.step(message)
		case c.idle():
			quiet++
		default:
			quiet = 0
		}
	}
}

func applyAheadAppFor(to uint64, name string) func(*pb.Message) bool {
	return func(message *pb.Message) bool {
		return message.GetType() == pb.MsgApp && message.GetFrom() == 1 && message.GetTo() == to &&
			applyAheadIndexOf(message, name) != 0
	}
}

func applyAheadIndexOf(message *pb.Message, name string) uint64 {
	for _, entry := range message.GetEntries() {
		if len(entry.GetData()) >= len(key{}) && string(entry.GetData()[len(key{}):]) == name {
			return entry.GetIndex()
		}
	}
	return 0
}

func applyAheadAckFrom(from uint64, index uint64) func(*pb.Message) bool {
	return func(message *pb.Message) bool {
		return message.GetType() == pb.MsgAppResp && message.GetFrom() == from && message.GetTo() == 1 &&
			!message.GetReject() && message.GetIndex() >= index
	}
}

func applyAheadReply(t *testing.T, reply <-chan response, within time.Duration) (response, bool) {
	t.Helper()
	select {
	case got := <-reply:
		return got, true
	case <-time.After(within):
		return response{}, false
	}
}

func applyAheadMachine(t *testing.T, ctx context.Context, group *Group) []string {
	t.Helper()
	data, err := group.MachineSnapshot(ctx)
	require.NoError(t, err)
	var entries []string
	require.NoError(t, json.Unmarshal(data, &entries))
	return entries
}

// applyAheadFlow is the 3-node "case B" of the apply pipeline: the leader's
// next append (second) is in flight when node 2's acknowledgement commits the
// first entry.
type applyAheadFlow struct {
	c                       *applyAheadCluster
	first, second           string
	firstReply, secondReply <-chan response
	firstIndex              uint64
	ack                     *pb.Message
	firstDone               *response
}

// openFlow stops with the second append held on the leader and node 2's
// acknowledgement of the first entry captured but not yet delivered.
func (c *applyAheadCluster) openFlow(ctx context.Context, first, second string) *applyAheadFlow {
	c.t.Helper()
	leader := c.groups[1]
	before := c.files[1].syncs.Load()
	flow := &applyAheadFlow{c: c, first: first, second: second}
	flow.firstReply = startJournalGatherProposal(ctx, leader, first)
	appendFirst := c.take(applyAheadAppFor(2, first))
	flow.firstIndex = applyAheadIndexOf(appendFirst, first)
	require.Eventually(c.t, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		return leader.appending == nil && c.files[1].syncs.Load() > before
	}, 5*time.Second, time.Millisecond, "the first append never finished")
	c.files[1].hold()
	flow.secondReply = startJournalGatherProposal(ctx, leader, second)
	c.files[1].waitBlocked(c.t)
	c.step(appendFirst)
	flow.ack = c.take(applyAheadAckFrom(2, flow.firstIndex))
	return flow
}

func (f *applyAheadFlow) deliverAck() { f.c.step(f.ack) }

// awaitFirst waits for the first entry's reply and remembers it for finish.
func (f *applyAheadFlow) awaitFirst(within time.Duration) (response, bool) {
	got, ok := applyAheadReply(f.c.t, f.firstReply, within)
	if ok {
		f.firstDone = &got
	}
	return got, ok
}

// finish releases the leader's append and commits the second entry.
func (f *applyAheadFlow) finish(ctx context.Context) {
	c := f.c
	c.files[1].release()
	appendSecond := c.take(applyAheadAppFor(2, f.second))
	secondIndex := applyAheadIndexOf(appendSecond, f.second)
	c.step(appendSecond)
	c.step(c.take(applyAheadAckFrom(2, secondIndex)))
	if f.firstDone == nil {
		got := awaitTestReadResult(c.t, ctx, f.firstReply)
		f.firstDone = &got
	}
	require.NoError(c.t, f.firstDone.err)
	require.NoError(c.t, awaitTestReadResult(c.t, ctx, f.secondReply).err)
	c.settle(ctx)
}

func requireApplyAheadAligned(t *testing.T, group *Group) {
	t.Helper()
	group.mu.Lock()
	defer group.mu.Unlock()
	require.NoError(t, group.terminal)
	require.Equal(t, group.applied, group.node.BasicStatus().Applied, "raft applied must track the group's applied index")
}

func TestApplyAheadRepliesWhenCommitArrivesDuringTheNextAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	flow := c.openFlow(ctx, "e1", "e2")
	flow.deliverAck()

	got, ok := flow.awaitFirst(2 * time.Second)
	require.True(t, ok, "the committed entry waited for the leader's next append to persist")
	require.NoError(t, got.err)
	require.Equal(t, []byte("applied e1"), got.body)
	_, early := applyAheadReply(t, flow.secondReply, 50*time.Millisecond)
	require.False(t, early, "the held entry cannot be answered before its own append")
	require.GreaterOrEqual(t, leader.Status().Applied, flow.firstIndex)
	requireApplyAheadAligned(t, leader)

	flow.finish(ctx)
	requireApplyAheadAligned(t, leader)
	require.Equal(t, []string{"e1", "e2"}, applyAheadMachine(t, ctx, leader))
}

func TestApplyAheadNeverAppliesBeforeLocalDurability(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	c.files[1].hold()
	reply := startJournalGatherProposal(ctx, leader, "e1")
	c.files[1].waitBlocked(t)
	var index uint64
	for _, id := range []uint64{2, 3} {
		message := c.take(applyAheadAppFor(id, "e1"))
		index = applyAheadIndexOf(message, "e1")
		c.step(message)
		c.step(c.take(applyAheadAckFrom(id, index)))
	}
	require.Equal(t, index, leader.Status().Commit, "both followers must have committed the entry past the leader's own write")
	_, early := applyAheadReply(t, reply, 150*time.Millisecond)
	require.False(t, early, "an entry the leader has not persisted was answered")
	require.Less(t, leader.Status().Applied, index, "an entry the leader has not persisted was applied")
	requireApplyAheadAligned(t, leader)

	c.files[1].release()
	got := awaitTestReadResult(t, ctx, reply)
	require.NoError(t, got.err)
	c.settle(ctx)
	requireApplyAheadAligned(t, leader)
}

func TestApplyAheadLeaderOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader, follower := c.groups[1], c.groups[2]
	first := startJournalGatherProposal(ctx, leader, "e1")
	appendFirst := c.take(applyAheadAppFor(2, "e1"))
	firstIndex := applyAheadIndexOf(appendFirst, "e1")
	c.step(appendFirst)
	ack := c.take(applyAheadAckFrom(2, firstIndex))
	// Node 2 now holds e1 in its published log, and does not know it is committed.
	second := startJournalGatherProposal(ctx, leader, "e2")
	appendSecond := c.take(applyAheadAppFor(2, "e2"))
	require.Less(t, appendSecond.GetCommit(), firstIndex)

	c.files[2].hold()
	c.step(appendSecond)
	c.files[2].waitBlocked(t)
	c.step(ack)
	notice := c.take(func(message *pb.Message) bool {
		return message.GetFrom() == 1 && message.GetTo() == 2 && message.GetCommit() >= firstIndex &&
			(message.GetType() == pb.MsgApp || message.GetType() == pb.MsgHeartbeat)
	})
	c.step(notice)
	status := follower.Status()
	require.GreaterOrEqual(t, status.Commit, firstIndex, "the follower must have learned the commit during its append")
	require.Less(t, status.Applied, firstIndex, "a follower applied an entry before its own append finished")
	requireApplyAheadAligned(t, follower)

	c.files[2].release()
	c.settle(ctx)
	for _, reply := range []<-chan response{first, second} {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err)
	}
	require.Equal(t, []string{"e1", "e2"}, applyAheadMachine(t, ctx, follower))
}

func TestApplyAheadSkipsPriorTermEntries(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	oldLeader, node := c.groups[1], c.groups[2]
	term := oldLeader.Status().Term
	prior := startJournalGatherProposal(ctx, oldLeader, "prior")
	var priorIndex uint64
	for _, id := range []uint64{2, 3} {
		appendPrior := c.take(applyAheadAppFor(id, "prior"))
		priorIndex = applyAheadIndexOf(appendPrior, "prior")
		c.step(appendPrior)
		c.take(applyAheadAckFrom(id, priorIndex)) // the peers hold the entry, and the old leader never learns that
	}
	require.Eventually(t, func() bool {
		node.mu.Lock()
		defer node.mu.Unlock()
		return node.appending == nil
	}, 5*time.Second, time.Millisecond)
	require.Less(t, node.Status().Commit, priorIndex)

	// A transfer request makes node 2 campaign without waiting for the lease.
	c.step(&pb.Message{Type: pb.MsgTimeoutNow.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(term)})
	vote := c.take(func(message *pb.Message) bool {
		return message.GetType() == pb.MsgVote && message.GetFrom() == 2 && message.GetTo() == 3
	})
	require.Equal(t, term+1, vote.GetTerm())
	require.Eventually(t, func() bool {
		node.mu.Lock()
		defer node.mu.Unlock()
		return node.appending == nil
	}, 5*time.Second, time.Millisecond)
	c.files[2].hold()
	c.step(vote)
	c.step(c.take(func(message *pb.Message) bool {
		return message.GetType() == pb.MsgVoteResp && message.GetFrom() == 3 && message.GetTo() == 2 && !message.GetReject()
	}))
	c.files[2].waitBlocked(t)
	require.Equal(t, uint64(2), node.Leader())
	// Past the tick guard no early take hands Raft's own apply of the prior
	// entry out: only applyAhead could apply it.
	for range earlyTakeTicks {
		require.NoError(t, node.Tick(ctx))
	}

	// Both peers acknowledge the new term's empty entry, committing it and the
	// prior-term entry beneath it while node 2's own append is still held.
	for deadline := time.Now().Add(5 * time.Second); node.Status().Commit <= priorIndex; {
		require.True(t, time.Now().Before(deadline), "the new leader's entry never reached a quorum of peers")
		message := c.take(func(message *pb.Message) bool {
			return (message.GetFrom() == 2 && message.GetTo() != 2) ||
				(message.GetTo() == 2 && message.GetTerm() == term+1)
		})
		c.step(message)
	}
	status := node.Status()
	require.Greater(t, status.Commit, priorIndex)
	require.Less(t, status.Applied, priorIndex, "a prior-term entry was applied ahead of Raft")
	requireApplyAheadAligned(t, node)

	c.files[2].release()
	c.stash = nil
	require.Eventually(t, func() bool { return node.Status().Applied >= status.Commit }, 10*time.Second, time.Millisecond)
	require.Equal(t, []string{"prior"}, applyAheadMachine(t, ctx, node))
	requireApplyAheadAligned(t, node)
	_, _ = applyAheadReply(t, prior, 0)
}

func TestApplyAheadCheckpointAtNextBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 2)
	leader := c.groups[1]
	firstIndex, err := leader.store.FirstIndex()
	require.NoError(t, err)
	var want []string
	for i := range 10 {
		first, second := fmt.Sprintf("a%d", i), fmt.Sprintf("b%d", i)
		flow := c.openFlow(ctx, first, second)
		flow.deliverAck()
		got, ok := flow.awaitFirst(2 * time.Second)
		require.True(t, ok, "iteration %d: the commit waited for the next append", i)
		require.NoError(t, got.err)
		requireApplyAheadAligned(t, leader)
		// Mid-flight, before the floor can be journaled.
		requireApplyAheadReplayable(t, c.files[1], i)
		flow.finish(ctx)
		want = append(want, first, second)
		requireApplyAheadReplayable(t, c.files[1], i)
	}
	requireApplyAheadAligned(t, leader)
	require.Equal(t, want, applyAheadMachine(t, ctx, leader))
	advanced, err := leader.store.FirstIndex()
	require.NoError(t, err)
	require.Greater(t, advanced, firstIndex, "the checkpoint cadence never trimmed the log")
}

// requireApplyAheadReplayable reopens the leader's last-synced prefix alone.
func requireApplyAheadReplayable(t *testing.T, file *applyAheadFile, round int) {
	t.Helper()
	dir := captureJournalQuorumPrefix(t, file.journalCommitFenceFile)
	node := openTestJournalGroupNode(t, dir, nil)
	image := openJournalQuorumMember(t, newTestCluster(t), node, 1, nil)
	last, err := image.store.LastIndex()
	require.NoError(t, err)
	commit := image.store.state.hard.GetCommit()
	require.LessOrEqual(t, image.store.state.snapshot.metadata.GetIndex(), commit, "round %d: snapshot above the journaled commit", round)
	require.LessOrEqual(t, commit, last, "round %d: commit above the journaled log", round)
	require.NoError(t, image.Close())
}

func TestApplyAheadAddsNoCommitOnlySync(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	// The default checkpoint cadence never fires here, so every sync below is
	// either entry-bearing or a standalone commit marker.
	c := openApplyAheadCluster(t, ctx, 0)
	before := c.files[1].syncs.Load()
	flow := c.openFlow(ctx, "e1", "e2")
	flow.deliverAck()
	got, ok := flow.awaitFirst(2 * time.Second)
	require.True(t, ok, "the commit waited for the next append")
	require.NoError(t, got.err)
	flow.finish(ctx)
	require.Equal(t, int64(2), c.files[1].syncs.Load()-before,
		"the leader must sync once per entry-bearing append and never for a commit marker alone")
	leader := c.groups[1]
	leader.mu.Lock()
	floor := leader.store.pendingCommit
	leader.mu.Unlock()
	commit := leader.Status().Commit
	require.Equal(t, commit, floor, "the unjournaled commit must stay a deferred floor")

	// Close journals the floor.
	require.NoError(t, leader.Close())
	image := openJournalQuorumMember(t, newTestCluster(t), openTestJournalGroupNode(t, captureJournalQuorumPrefix(t, c.files[1].journalCommitFenceFile), nil), 1, nil)
	require.Equal(t, commit, image.store.state.hard.GetCommit(), "close must journal the commit floor")
}

func TestApplyAheadWaitsForHandedEntries(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	flow := c.openFlow(ctx, "e1", "e2")
	// Raft has handed entries out that the held job has not applied yet:
	// applying ahead of them would reorder the apply stream.
	leader.mu.Lock()
	require.NotNil(t, leader.appending)
	require.Nil(t, leader.appending.apply)
	leader.appending.apply = &pb.Message{}
	leader.mu.Unlock()
	flow.deliverAck()
	status := leader.Status()
	require.Equal(t, flow.firstIndex, status.Commit)
	require.Less(t, status.Applied, flow.firstIndex, "apply ahead ran over entries the held job still owes")
	_, early := applyAheadReply(t, flow.firstReply, 100*time.Millisecond)
	require.False(t, early)

	func() {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		require.NoError(t, leader.applyAhead(leader.node.BasicStatus()))
		require.Less(t, leader.applied, flow.firstIndex)
		leader.appending.apply = nil
		// With the job owing nothing, the same call applies the committed entry.
		require.NoError(t, leader.applyAhead(leader.node.BasicStatus()))
		require.Equal(t, flow.firstIndex, leader.applied)
		require.Equal(t, flow.firstIndex, leader.node.BasicStatus().Applied)
		// A repeat has nothing left to do and must leave Raft alone.
		require.NoError(t, leader.applyAhead(leader.node.BasicStatus()))
		require.Equal(t, flow.firstIndex, leader.node.BasicStatus().Applied)
	}()

	flow.finish(ctx)
	require.Equal(t, []string{"e1", "e2"}, applyAheadMachine(t, ctx, leader))
}

// A held leader whose commit has passed its applied index, with raft's hand-out
// parked behind a fake pending apply so the real hook cannot run.
func applyAheadParked(t *testing.T, ctx context.Context) (*applyAheadCluster, *applyAheadFlow) {
	t.Helper()
	c := openApplyAheadCluster(t, ctx, 0)
	flow := c.openFlow(ctx, "e1", "e2")
	leader := c.groups[1]
	leader.mu.Lock()
	leader.appending.apply = &pb.Message{}
	leader.mu.Unlock()
	flow.deliverAck()
	require.Equal(t, flow.firstIndex, leader.Status().Commit)
	leader.mu.Lock()
	leader.appending.apply = nil
	leader.mu.Unlock()
	return c, flow
}

func TestApplyAheadStaysIdleOutsideItsPreconditions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c, flow := applyAheadParked(t, ctx)
	leader := c.groups[1]
	leader.mu.Lock()
	status, applied, job := leader.node.BasicStatus(), leader.applied, leader.appending
	leader.mu.Unlock()
	require.Greater(t, status.GetCommit(), applied)

	// Each case changes one precondition and must leave the group untouched.
	idle := func(name string, status raft.BasicStatus, mutate func() (restore func())) {
		t.Helper()
		leader.mu.Lock()
		defer leader.mu.Unlock()
		if mutate != nil {
			defer mutate()()
		}
		require.NoError(t, leader.applyAhead(status), name)
		require.Equal(t, applied, leader.applied, name)
	}
	idle("catalog group", status, func() func() {
		leader.cfg.DeferJournalCommit = false
		return func() { leader.cfg.DeferJournalCommit = true }
	})
	idle("no append in flight", status, func() func() {
		leader.appending = nil
		return func() { leader.appending = job }
	})
	idle("exclusive waiter", status, func() func() {
		leader.exclusiveWaiters = 1
		return func() { leader.exclusiveWaiters = 0 }
	})
	idle("stopped group", status, func() func() {
		leader.terminal = ErrStopped
		return func() { leader.terminal = nil }
	})
	notLeader := status
	notLeader.RaftState = raft.StateFollower
	idle("follower", notLeader, nil)
	otherTerm := status
	otherTerm.HardState = &pb.HardState{Term: new(status.GetTerm() + 1), Commit: new(status.GetCommit())}
	idle("prior term", otherTerm, nil)
	behind := status
	behind.HardState = &pb.HardState{Term: new(status.GetTerm()), Commit: new(applied)}
	idle("nothing committed past applied", behind, nil)

	// A configuration entry is left to Raft's own hand-out, found without a read.
	idle("configuration entry", status, func() func() {
		ref := leader.store.state.entries[applied-leader.store.state.snapshot.metadata.GetIndex()]
		entry := leader.store.node.recentEntries.lookup(ref)
		require.NotNil(t, entry)
		original := entry.GetType()
		entry.Type = pb.EntryConfChange.Enum()
		return func() { entry.Type = original.Enum() }
	})

	// An entry the cache no longer holds is read, and a bad read is an error.
	applyAheadCorrupt(t, leader, c.files[1], flow.firstIndex)
	leader.mu.Lock()
	err := leader.applyAhead(status)
	leader.mu.Unlock()
	require.ErrorIs(t, err, errJournalCorrupt)
}

// applyAheadCorrupt alters the stored bytes of one entry and forgets its cached copy.
func applyAheadCorrupt(t *testing.T, group *Group, file *applyAheadFile, index uint64) {
	t.Helper()
	group.mu.Lock()
	ref := group.store.state.entries[index-group.store.state.snapshot.metadata.GetIndex()-1]
	group.store.node.recentEntries.clear()
	group.mu.Unlock()
	disk, err := os.OpenFile(file.Name(), os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = disk.WriteAt([]byte{0}, ref.offset)
	require.NoError(t, err)
	require.NoError(t, disk.Close())
}

func TestApplyAheadReadFailureStopsTheGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	flow := c.openFlow(ctx, "e1", "e2")
	applyAheadCorrupt(t, leader, c.files[1], flow.firstIndex)

	err := leader.Step(ctx, flow.ack)
	require.ErrorIs(t, err, errJournalCorrupt)
	leader.mu.Lock()
	require.ErrorIs(t, leader.terminal, ErrStopped)
	leader.mu.Unlock()
	got, ok := flow.awaitFirst(2 * time.Second)
	require.True(t, ok)
	require.ErrorIs(t, got.err, ErrLeadershipLost, "an entry that cannot be read back must never be answered as applied")
}

func TestApplyAheadRefusesAnUnreadableTerm(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c, _ := applyAheadParked(t, ctx)
	leader := c.groups[1]
	leader.mu.Lock()
	defer leader.mu.Unlock()
	status := leader.node.BasicStatus()
	applied, base := leader.applied, leader.store.state.snapshot.metadata.Index
	defer func() { leader.applied, leader.store.state.snapshot.metadata.Index = applied, base }()
	// A log that starts above the applied index cannot name the next term.
	leader.applied = 0
	leader.store.state.snapshot.metadata.Index = new(applied + 1)
	require.ErrorIs(t, leader.applyAhead(status), raft.ErrCompacted)
}

func TestApplyAheadUnderLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 16)
	leader := c.groups[1]
	rng := rand.New(rand.NewPCG(21, 0xc21))

	var stepErr atomic.Pointer[error]
	stopPump, stopHolds := make(chan struct{}), make(chan struct{})
	var background sync.WaitGroup
	background.Add(2)
	go func() {
		defer background.Done()
		for {
			var batch []*pb.Message
			select {
			case <-stopPump:
				return
			case message := <-c.out:
				batch = append(batch, message)
			}
			time.Sleep(time.Millisecond)
			for len(batch) < 64 {
				select {
				case message := <-c.out:
					batch = append(batch, message)
					continue
				default:
				}
				break
			}
			rng.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
			for _, message := range batch {
				if group := c.groups[message.GetTo()]; group != nil {
					if err := group.Step(ctx, message); err != nil {
						stepErr.CompareAndSwap(nil, &err)
					}
				}
			}
		}
	}()
	go func() {
		defer background.Done()
		holds := rand.New(rand.NewPCG(21, 0xc22))
		for {
			select {
			case <-stopHolds:
				c.files[1].release()
				return
			case <-time.After(time.Duration(holds.IntN(3000)) * time.Microsecond):
			}
			c.files[1].hold()
			time.Sleep(time.Duration(holds.IntN(4000)) * time.Microsecond)
			c.files[1].release()
		}
	}()

	const workers, each = 4, 100
	var proposers sync.WaitGroup
	failures := make(chan error, workers*each)
	for worker := range workers {
		proposers.Add(1)
		go func() {
			defer proposers.Done()
			for i := range each {
				data := fmt.Sprintf("w%d-%d", worker, i)
				body, err := leader.Propose(ctx, []byte(data))
				if err == nil && string(body) != "applied "+data {
					err = fmt.Errorf("reply %q for %q", body, data)
				}
				if err != nil {
					failures <- err
				}
			}
		}()
	}
	proposers.Wait()
	close(stopHolds)
	close(stopPump)
	background.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}
	if err := stepErr.Load(); err != nil {
		require.NoError(t, *err)
	}
	c.settle(ctx)
	want := applyAheadMachine(t, ctx, leader)
	require.Len(t, want, workers*each)
	for _, id := range []uint64{1, 2, 3} {
		requireApplyAheadAligned(t, c.groups[id])
		require.Equal(t, want, applyAheadMachine(t, ctx, c.groups[id]), "node %d diverged", id)
	}
}
