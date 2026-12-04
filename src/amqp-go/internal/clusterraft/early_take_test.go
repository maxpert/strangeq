package clusterraft

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// T1: commands proposed while the leader's append is held reach the
// followers before the append completes, and the leader journals all of them
// in one further write once it does.
func TestEarlyTakeSendsProposalsDuringAHeldAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]

	c.files[1].hold()
	replies := []<-chan response{startJournalGatherProposal(ctx, leader, "e1")}
	c.files[1].waitBlocked(t)
	held := c.files[1].syncs.Load()
	for _, name := range []string{"e2", "e3", "e4"} {
		replies = append(replies, startJournalGatherProposal(ctx, leader, name))
		for _, id := range []uint64{2, 3} {
			c.step(c.take(applyAheadAppFor(id, name))) // fails the test when it waits for the held append
		}
	}
	c.files[1].release()
	require.Eventually(t, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		return leader.appending == nil && !leader.node.HasReady()
	}, 5*time.Second, time.Millisecond, "the leader never finished its writes")
	require.EqualValues(t, 2, c.files[1].syncs.Load()-held,
		"the held append, then one write for every command taken behind it")

	c.settle(ctx)
	for _, reply := range replies {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err)
	}
	for id, group := range c.groups {
		require.Equal(t, []string{"e1", "e2", "e3", "e4"}, applyAheadMachine(t, ctx, group), "node %d", id)
	}
}

// none fails if a matching message is emitted within d; the rest is stashed.
// Messages already stashed are not checked.
func (c *applyAheadCluster) none(match func(*pb.Message) bool, d time.Duration, why string) {
	c.t.Helper()
	deadline := time.After(d)
	for {
		select {
		case message := <-c.out:
			require.False(c.t, match(message), "%s: %v", why, message)
			c.stash = append(c.stash, message)
		case <-deadline:
			return
		}
	}
}

// replicate hands name's append to both followers and their acks to node 1.
func (c *applyAheadCluster) replicate(name string) uint64 {
	c.t.Helper()
	var index uint64
	for _, id := range []uint64{2, 3} {
		message := c.take(applyAheadAppFor(id, name))
		index = applyAheadIndexOf(message, name)
		c.step(message)
		c.step(c.take(applyAheadAckFrom(id, index)))
	}
	return index
}

// published proposes name on an idle leader and waits for its write, leaving
// its appends to the followers undelivered.
func (c *applyAheadCluster) published(ctx context.Context, name string) (<-chan response, *pb.Message) {
	c.t.Helper()
	leader := c.groups[1]
	before := c.files[1].syncs.Load()
	reply := startJournalGatherProposal(ctx, leader, name)
	message := c.take(applyAheadAppFor(2, name))
	require.Eventually(c.t, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		return leader.appending == nil && c.files[1].syncs.Load() > before
	}, 5*time.Second, time.Millisecond, "the append of %s never finished", name)
	return reply, message
}

func earlyTakeMatch(group *Group) (match uint64) {
	group.mu.Lock()
	defer group.mu.Unlock()
	group.node.WithProgress(func(id uint64, _ raft.ProgressType, progress tracker.Progress) {
		if id == group.cfg.ID {
			match = progress.Match
		}
	})
	return match
}

// earlyTakeImage opens node 1's last-synced journal alone and returns the
// commands its log holds.
func earlyTakeImage(t *testing.T, file *applyAheadFile) []string {
	t.Helper()
	image := openJournalQuorumMember(t, newTestCluster(t), openTestJournalGroupNode(t, captureJournalQuorumPrefix(t, file.journalCommitFenceFile), nil), 1, nil)
	defer func() { require.NoError(t, image.Close()) }()
	first, err := image.store.FirstIndex()
	require.NoError(t, err)
	last, err := image.store.LastIndex()
	require.NoError(t, err)
	commit := image.store.state.hard.GetCommit()
	require.LessOrEqual(t, image.store.state.snapshot.metadata.GetIndex(), commit, "snapshot above the journaled commit")
	require.LessOrEqual(t, commit, last, "commit above the journaled log")
	var commands []string
	if last >= first {
		entries, err := image.store.Entries(first, last+1, 1<<30)
		require.NoError(t, err)
		for _, entry := range entries {
			if data := entry.GetData(); entry.GetType() == pb.EntryNormal && len(data) > len(key{}) {
				commands = append(commands, string(data[len(key{}):]))
			}
		}
	}
	return commands
}

// earlyTakeLog returns the first and last index of group's log.
func earlyTakeLog(group *Group) (first, last uint64) {
	group.mu.Lock()
	defer group.mu.Unlock()
	first, _ = group.store.FirstIndex()
	last, _ = group.store.LastIndex()
	return first, last
}

func earlyTakeSent(from uint64) func(*pb.Message) bool {
	return func(message *pb.Message) bool {
		return message.GetFrom() == from && message.GetTo() != from
	}
}

// T2a: a parked entry is never counted with the leader's own vote before the
// leader's write of it is synced, however its predecessor completes.
func TestEarlyTakeSelfVoteWaitsForTheLeadersOwnWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	c.files[1].hold()
	replies := []<-chan response{startJournalGatherProposal(ctx, leader, "e1")}
	c.files[1].waitBlocked(t)
	replies = append(replies, startJournalGatherProposal(ctx, leader, "e2"))
	first := c.take(applyAheadAppFor(2, "e1"))
	second := c.take(applyAheadAppFor(2, "e2"))
	index := applyAheadIndexOf(second, "e2")
	c.step(first)
	c.step(second)
	c.step(c.take(applyAheadAckFrom(2, index)))
	below := func(stage string) {
		t.Helper()
		require.Less(t, leader.Status().Commit, index, "%s: one follower and no leader write committed the entry", stage)
		require.Less(t, earlyTakeMatch(leader), index, "%s: the leader counted a write it has not synced", stage)
	}
	below("job 1 held")
	c.files[1].passOne(t) // job 1 synced; the batch holding e2 is now held
	below("batch held")
	c.files[1].release()
	require.Eventually(t, func() bool { return leader.Status().Commit >= index }, 5*time.Second, time.Millisecond)

	replies = append(replies, startJournalGatherProposal(ctx, leader, "e3"))
	c.settle(ctx)
	for _, reply := range replies {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err)
	}
	for id, group := range c.groups {
		require.Equal(t, []string{"e1", "e2", "e3"}, applyAheadMachine(t, ctx, group), "node %d", id)
	}
}

// T2b: both followers commit a parked entry; its local effect still waits for
// the leader's write, and a close that drops the batch leaves a valid journal.
func TestEarlyTakeBothAcksLeaveTheLocalEffectToTheLeadersWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	c.files[1].hold()
	replies := []<-chan response{startJournalGatherProposal(ctx, leader, "e1")}
	c.files[1].waitBlocked(t)
	replies = append(replies, startJournalGatherProposal(ctx, leader, "e2"))
	var index uint64
	for _, id := range []uint64{2, 3} {
		first := c.take(applyAheadAppFor(id, "e1"))
		second := c.take(applyAheadAppFor(id, "e2"))
		index = applyAheadIndexOf(second, "e2")
		c.step(first)
		c.step(second)
		c.step(c.take(applyAheadAckFrom(id, index)))
	}
	require.Equal(t, index, leader.Status().Commit)
	require.Less(t, leader.Status().Applied, index, "an entry the leader has not synced was applied")
	for _, reply := range replies {
		_, early := applyAheadReply(t, reply, 100*time.Millisecond)
		require.False(t, early, "an entry the leader has not synced was answered")
	}

	closed := make(chan error, 1)
	go func() { closed <- leader.Close() }()
	select {
	case <-leader.Done():
	case <-ctx.Done():
		t.Fatal("Close never stopped the group")
	}
	for _, reply := range replies {
		require.ErrorIs(t, awaitTestReadResult(t, ctx, reply).err, ErrLeadershipLost)
	}
	c.files[1].release()
	require.NoError(t, <-closed)
	earlyTakeImage(t, c.files[1])
}

// T3: crash images around a held job and a parked batch. Every answered
// command is durable exactly once; a parked one at most once.
func TestEarlyTakeCrashImages(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	answered := map[string]bool{}
	replies := map[string]<-chan response{}
	check := func(stage string) {
		t.Helper()
		for name, reply := range replies {
			if got, ok := applyAheadReply(t, reply, 0); ok {
				require.NoError(t, got.err, "%s: %s", stage, name)
				answered[name] = true
				delete(replies, name)
			}
		}
		commands := earlyTakeImage(t, c.files[1])
		for _, name := range []string{"e1", "e2"} {
			n := 0
			for _, command := range commands {
				if command == name {
					n++
				}
			}
			require.LessOrEqual(t, n, 1, "%s: %s journaled twice", stage, name)
			if answered[name] {
				require.Equal(t, 1, n, "%s: %s was answered and is not durable", stage, name)
			}
		}
	}
	c.files[1].hold()
	replies["e1"] = startJournalGatherProposal(ctx, leader, "e1")
	c.files[1].waitBlocked(t)
	check("job 1 unsynced")
	replies["e2"] = startJournalGatherProposal(ctx, leader, "e2")
	for _, id := range []uint64{2, 3} {
		first := c.take(applyAheadAppFor(id, "e1"))
		second := c.take(applyAheadAppFor(id, "e2"))
		c.step(first)
		c.step(second)
		c.step(c.take(applyAheadAckFrom(id, applyAheadIndexOf(second, "e2"))))
	}
	check("job 1 unsynced, batch parked")
	c.files[1].passOne(t)
	require.Eventually(t, func() bool {
		got, ok := applyAheadReply(t, replies["e1"], 0)
		if ok {
			require.NoError(t, got.err)
			answered["e1"] = true
			delete(replies, "e1")
		}
		return ok
	}, 5*time.Second, time.Millisecond, "e1 is committed and durable and was not answered")
	check("job 1 synced, batch unsynced")
	c.files[1].release()
	require.NoError(t, awaitTestReadResult(t, ctx, replies["e2"]).err)
	answered["e2"] = true
	delete(replies, "e2")
	check("batch synced")
}

// earlyTakeGuardWindow leaves node 1 with e2 in flight past the tick guard, a
// batch parked whose commit names a1, and a2 committed by the ack it returns
// undelivered. a1 is answered at the early take; replies are a2's and e2's.
func earlyTakeGuardWindow(t *testing.T, ctx context.Context, c *applyAheadCluster) (ack *pb.Message, a2 uint64, replies []<-chan response) {
	t.Helper()
	leader := c.groups[1]
	r1, app1 := c.published(ctx, "a1")
	r2, app2 := c.published(ctx, "a2")
	c.files[1].hold()
	replies = []<-chan response{r2, startJournalGatherProposal(ctx, leader, "e2")}
	c.files[1].waitBlocked(t)
	c.step(app1)
	ack1 := c.take(applyAheadAckFrom(2, applyAheadIndexOf(app1, "a1")))
	a2 = applyAheadIndexOf(app2, "a2")
	c.step(app2)
	ack = c.take(applyAheadAckFrom(2, a2))
	c.step(ack1)
	got, ok := applyAheadReply(t, r1, 2*time.Second)
	require.True(t, ok, "a1 waited for the held append")
	require.NoError(t, got.err)
	leader.mu.Lock()
	require.NotNil(t, leader.parked, "the commit of a1 was not taken early")
	leader.mu.Unlock()
	for range 2 {
		require.NoError(t, leader.Tick(ctx))
	}
	return ack, a2, replies
}

// T4: the commit floor and checkpoints pass a parked commit; the group stays
// live, and checkpoints keep trimming while a batch is always parked.
func TestEarlyTakeFloorAndCheckpointPassAParkedCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 2)
	leader := c.groups[1]
	ack, a2, replies := earlyTakeGuardWindow(t, ctx, c)
	c.step(ack)
	require.Eventually(t, func() bool { return leader.Status().Applied >= a2 }, 5*time.Second, time.Millisecond)
	c.files[1].release()
	c.settle(ctx)
	for _, reply := range replies {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err)
	}
	requireApplyAheadAligned(t, leader)

	const rounds = 50
	firstIndex, _ := earlyTakeLog(leader)
	want := applyAheadMachine(t, ctx, leader)
	c.files[1].hold()
	replies = []<-chan response{startJournalGatherProposal(ctx, leader, "p0")}
	c.files[1].waitBlocked(t)
	c.replicate("p0")
	want = append(want, "p0")
	for i := 1; i <= rounds; i++ {
		name := fmt.Sprintf("p%d", i)
		replies = append(replies, startJournalGatherProposal(ctx, leader, name))
		want = append(want, name)
		c.replicate(name)
		earlyTakeAdvance(t, leader, c.files[1])
	}
	trimmed, _ := earlyTakeLog(leader)
	require.Greater(t, trimmed, firstIndex, "no checkpoint trimmed the log while batches were parked")
	c.files[1].release()
	c.settle(ctx)
	for _, reply := range replies {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err)
	}
	requireApplyAheadAligned(t, leader)
	require.Equal(t, want, applyAheadMachine(t, ctx, leader))
}

// earlyTakeAdvance lets the held job's sync through and passes held syncs
// until the group holds its next job in flight with its lock free. Between
// jobs a checkpoint can come due; it syncs its commit and snapshot records
// under the group's lock, so a held sync whose frame appends no entries is
// passed as well. The held frame says which kind it is, so nothing here
// depends on when the group's lock happens to be free.
func earlyTakeAdvance(t *testing.T, group *Group, file *applyAheadFile) {
	t.Helper()
	file.passOne(t)
	require.Eventually(t, func() bool {
		file.mu.Lock()
		defer file.mu.Unlock()
		if file.blocked == 0 || file.pass != 0 {
			return false // the writer is between syncs
		}
		if !file.heldFrameAppends(t) {
			file.pass++
			file.wake.Broadcast()
			return false
		}
		if !group.mu.TryLock() {
			return false
		}
		defer group.mu.Unlock()
		return group.appending != nil
	}, 5*time.Second, time.Millisecond, "the group never started its next job")
}

// T5: normal entries committed during a held append are answered before it
// completes; a committed configuration entry waits for a boundary with
// nothing parked and stops further early sends.
func TestEarlyTakeApplyStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	flow := c.openFlow(ctx, "n1", "n2")
	flow.deliverAck()
	got, ok := flow.awaitFirst(2 * time.Second)
	require.True(t, ok, "the committed entry waited for the held append")
	require.NoError(t, got.err)
	flow.finish(ctx)

	rx, appX := c.published(ctx, "x")
	learner := make(chan error, 1)
	go func() { learner <- leader.AddLearner(ctx, 4) }()
	conf := c.take(func(message *pb.Message) bool {
		return message.GetType() == pb.MsgApp && message.GetFrom() == 1 && message.GetTo() == 2 &&
			slices.ContainsFunc(message.GetEntries(), func(entry *pb.Entry) bool { return entry.GetType() == pb.EntryConfChange })
	})
	confIndex := conf.GetEntries()[len(conf.GetEntries())-1].GetIndex()
	require.Eventually(t, func() bool {
		_, last := earlyTakeLog(leader)
		return last >= confIndex
	}, 5*time.Second, time.Millisecond)
	c.files[1].hold()
	replies := []<-chan response{rx, startJournalGatherProposal(ctx, leader, "e1")}
	c.files[1].waitBlocked(t)
	c.step(appX)
	c.step(conf)
	c.step(c.take(applyAheadAckFrom(2, confIndex)))
	require.GreaterOrEqual(t, leader.Status().Commit, confIndex)
	_, early := applyAheadReply(t, rx, 100*time.Millisecond)
	require.False(t, early, "x shares its apply with a configuration entry and must wait with it")
	require.NotContains(t, leader.Status().Learners, uint64(4), "a configuration entry was applied during a held append")
	replies = append(replies, startJournalGatherProposal(ctx, leader, "e2"))
	c.none(applyAheadAppFor(2, "e2"), 200*time.Millisecond, "an early take passed a held configuration apply")

	c.files[1].release()
	c.settle(ctx)
	require.NoError(t, <-learner)
	require.Contains(t, leader.Status().Learners, uint64(4))
	for _, reply := range replies {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err)
	}
	for _, id := range []uint64{1, 2, 3} {
		requireApplyAheadAligned(t, c.groups[id])
		require.Equal(t, []string{"n1", "n2", "x", "e1", "e2"}, applyAheadMachine(t, ctx, c.groups[id]), "node %d", id)
	}
}

// T7: a leader whose write is stuck goes silent within two ticks.
func TestEarlyTakeStopsOnAStalledWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	c.files[1].hold()
	replies := []<-chan response{startJournalGatherProposal(ctx, leader, "e1")}
	c.files[1].waitBlocked(t)
	for range 2 {
		require.NoError(t, leader.Tick(ctx))
	}
	c.none(func(*pb.Message) bool { return false }, 20*time.Millisecond, "")
	replies = append(replies, startJournalGatherProposal(ctx, leader, "e2"))
	for range 4 {
		require.NoError(t, leader.Tick(ctx))
	}
	c.none(func(message *pb.Message) bool {
		return message.GetFrom() == 1 && (message.GetType() == pb.MsgApp || message.GetType() == pb.MsgHeartbeat)
	}, 200*time.Millisecond, "a leader with a stalled write kept its followers")
	c.files[1].release()
	c.settle(ctx)
	for _, reply := range replies {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err)
	}
}

// T8: a leader deposed with a batch parked converges on the new leader's log;
// as a follower with a held sync it sends nothing, and its buffered-input
// counts follow the inputs still in RawNode.
func TestEarlyTakeStepDownWithABatchParked(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	old, next := c.groups[1], c.groups[2]
	term := old.Status().Term
	c.files[1].hold()
	replies := []<-chan response{startJournalGatherProposal(ctx, old, "e1")}
	c.files[1].waitBlocked(t)
	replies = append(replies, startJournalGatherProposal(ctx, old, "e2"))
	c.take(applyAheadAppFor(2, "e2"))

	c.step(&pb.Message{Type: pb.MsgTimeoutNow.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(term)})
	c.step(c.take(func(message *pb.Message) bool {
		return message.GetType() == pb.MsgVote && message.GetFrom() == 2 && message.GetTo() == 3
	}))
	c.step(c.take(func(message *pb.Message) bool {
		return message.GetType() == pb.MsgVoteResp && message.GetFrom() == 3 && message.GetTo() == 2 && !message.GetReject()
	}))
	require.Eventually(t, func() bool { return next.Leader() == 2 }, 5*time.Second, time.Millisecond)
	c.step(c.take(func(message *pb.Message) bool {
		return message.GetType() == pb.MsgApp && message.GetFrom() == 2 && message.GetTo() == 1 && message.GetTerm() > term
	}))
	for range 2 {
		require.NoError(t, next.Tick(ctx))
	}
	c.step(c.take(func(message *pb.Message) bool {
		return message.GetType() == pb.MsgHeartbeat && message.GetFrom() == 2 && message.GetTo() == 1
	}))
	c.none(earlyTakeSent(1), 200*time.Millisecond, "a follower whose sync is held answered")
	buffered := func(stage string) {
		t.Helper()
		old.mu.Lock()
		defer old.mu.Unlock()
		require.Equal(t, 2, old.bufferedOps, "%s: the two inputs still in RawNode", stage)
	}
	buffered("job 1 held")
	c.files[1].passOne(t) // job 1 synced; the batch holding e2 is now held
	buffered("batch held")

	c.files[1].release()
	c.settle(ctx)
	for _, reply := range replies {
		_ = awaitTestReadResult(t, ctx, reply)
	}
	want := applyAheadMachine(t, ctx, next)
	for _, id := range []uint64{1, 2, 3} {
		requireApplyAheadAligned(t, c.groups[id])
		require.Equal(t, want, applyAheadMachine(t, ctx, c.groups[id]), "node %d", id)
	}
}

// T9: exclusive changes wait for the held job and the parked batch, and
// journal after both.
func TestEarlyTakeExclusiveChangesFollowTheBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	exclusive := func(name string, change func() error) {
		t.Helper()
		c.files[1].hold()
		replies := []<-chan response{startJournalGatherProposal(ctx, leader, name+"1")}
		c.files[1].waitBlocked(t)
		replies = append(replies, startJournalGatherProposal(ctx, leader, name+"2"))
		// name2 was taken early: its MsgApps are out. Past the tick guard the
		// followers' acks are not taken early: they leave a Ready committing
		// the parked entry above the leader's log for the exclusive drain,
		// which must plan the batch first.
		apps := map[uint64][]*pb.Message{}
		var index uint64
		for _, id := range []uint64{2, 3} {
			// A follower probed after the last round gets both in one MsgApp.
			second := c.take(applyAheadAppFor(id, name+"2"))
			index = applyAheadIndexOf(second, name+"2")
			if applyAheadIndexOf(second, name+"1") == 0 {
				apps[id] = append(apps[id], c.take(applyAheadAppFor(id, name+"1")))
			}
			apps[id] = append(apps[id], second)
		}
		for range earlyTakeTicks {
			require.NoError(t, leader.Tick(ctx))
		}
		for _, id := range []uint64{2, 3} {
			for _, app := range apps[id] {
				c.step(app)
			}
			c.step(c.take(applyAheadAckFrom(id, index)))
		}
		require.Equal(t, index, leader.Status().Commit, name)
		done := make(chan error, 1)
		go func() { done <- change() }()
		require.Eventually(t, func() bool {
			leader.mu.Lock()
			defer leader.mu.Unlock()
			return leader.exclusiveWaiters > 0
		}, 5*time.Second, time.Millisecond)
		c.files[1].release()
		// Peer messages are refused while the change waits for the writer.
		require.Eventually(t, func() bool {
			leader.mu.Lock()
			defer leader.mu.Unlock()
			return leader.exclusiveWaiters == 0
		}, 5*time.Second, time.Millisecond)
		c.settle(ctx)
		require.NoError(t, <-done, name)
		for _, reply := range replies {
			require.NoError(t, awaitTestReadResult(t, ctx, reply).err, name)
		}
	}
	exclusive("s", func() error { return leader.Snapshot(ctx) })
	exclusive("m", func() error { return leader.AddLearner(ctx, 4) })
	require.Equal(t, []string{"s1", "s2", "m1", "m2"}, applyAheadMachine(t, ctx, leader))
	require.Contains(t, leader.Status().Learners, uint64(4))
	requireApplyAheadAligned(t, leader)
}

// T10: Close with a job held and a batch parked fails the proposers at once,
// releases the batch's accounting and leaves a clean journal.
func TestEarlyTakeCloseDropsTheParkedBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	c.files[1].hold()
	replies := []<-chan response{startJournalGatherProposal(ctx, leader, "e1")}
	c.files[1].waitBlocked(t)
	replies = append(replies, startJournalGatherProposal(ctx, leader, "e2"))
	c.take(applyAheadAppFor(2, "e2"))
	closed := make(chan error, 1)
	go func() { closed <- leader.Close() }()
	select {
	case <-leader.Done():
	case <-ctx.Done():
		t.Fatal("Close never stopped the group")
	}
	for _, reply := range replies {
		got, ok := applyAheadReply(t, reply, time.Second)
		require.True(t, ok, "Close left a proposer waiting on the held writer")
		require.ErrorIs(t, got.err, ErrLeadershipLost)
	}
	leader.mu.Lock()
	parked, bounded, inbound := leader.parked, leader.boundedQueued, leader.inboundQueued
	leader.mu.Unlock()
	require.Nil(t, parked, "the stopped group kept the batch and its charges")
	require.Zero(t, bounded)
	require.Zero(t, inbound)
	c.files[1].release()
	require.NoError(t, <-closed)
	require.NotContains(t, earlyTakeImage(t, c.files[1]), "e2")
}

// T11: applyAhead answers a commit that arrives while the job in flight is
// older than the tick guard, and the batch then plans above the raised floor.
func TestEarlyTakeApplyAheadPastTheTickGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	ack, a2, replies := earlyTakeGuardWindow(t, ctx, c)
	c.step(ack)
	got, ok := applyAheadReply(t, replies[0], 2*time.Second)
	require.True(t, ok, "a2 waited for a write older than the guard")
	require.NoError(t, got.err)
	require.GreaterOrEqual(t, leader.Status().Applied, a2)
	c.files[1].release()
	c.settle(ctx)
	require.NoError(t, awaitTestReadResult(t, ctx, replies[1]).err)
	requireApplyAheadAligned(t, leader)
	require.Equal(t, []string{"a1", "a2", "e2"}, applyAheadMachine(t, ctx, leader))
}

// T12: an early take journals nothing while the job is in flight, even when
// its applies pass the checkpoint cadence.
func TestEarlyTakeWritesNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 2)
	leader := c.groups[1]
	var replies []<-chan response
	var appends []*pb.Message
	for _, name := range []string{"a1", "a2", "a3"} {
		reply, message := c.published(ctx, name)
		replies, appends = append(replies, reply), append(appends, message)
	}
	c.files[1].hold()
	replies = append(replies, startJournalGatherProposal(ctx, leader, "e1"))
	c.files[1].waitBlocked(t)
	size := func() int64 {
		info, err := os.Stat(c.files[1].Name())
		require.NoError(t, err)
		return info.Size()
	}
	before := size()
	for _, message := range appends {
		c.step(message)
	}
	c.step(c.take(applyAheadAckFrom(2, applyAheadIndexOf(appends[2], "a3"))))
	got, ok := applyAheadReply(t, replies[2], 2*time.Second)
	require.True(t, ok, "a3 waited for the held append")
	require.NoError(t, got.err)
	replies = slices.Delete(replies, 2, 3) // answered
	replies = append(replies, startJournalGatherProposal(ctx, leader, "e2"))
	c.step(c.take(applyAheadAppFor(2, "e2")))
	require.Equal(t, before, size(), "the journal grew while its group's write was in flight")
	c.files[1].release()
	c.settle(ctx)
	for _, reply := range replies {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err)
	}
	requireApplyAheadAligned(t, leader)
}
