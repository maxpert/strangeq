package clusterraft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

const earlyRecoveryReplyWindow = time.Second

func earlyRecoveryAwait(t *testing.T, ctx context.Context, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatalf("never reached: %s", what)
	}
}

func earlyRecoveryWaitBuffered(t *testing.T, group *Group, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.bufferedOps == want
	}, 2*time.Second, time.Millisecond, "the proposal must buffer behind the in-flight append")
}

// earlyRecoveryReply waits for the reply window and reports, without
// stopping the test, whether the reply arrived while the next append was held.
func earlyRecoveryReply(t *testing.T, replies <-chan response, what string, group *Group) (response, bool) {
	t.Helper()
	started := time.Now()
	select {
	case got := <-replies:
		return got, true
	case <-time.After(earlyRecoveryReplyWindow):
		status := group.Status()
		t.Errorf("reply arrives while the next append is held: no reply for %s after %v (applied=%d commit=%d)",
			what, time.Since(started).Round(time.Millisecond), status.Applied, status.Commit)
		return response{}, false
	}
}

func earlyRecoveryRequireReplayable(t *testing.T, group *Group) {
	t.Helper()
	hard, _, err := group.store.InitialState()
	require.NoError(t, err)
	first, err := group.store.FirstIndex()
	require.NoError(t, err)
	last, err := group.store.LastIndex()
	require.NoError(t, err)
	require.LessOrEqual(t, first-1, hard.GetCommit(), "checkpoint index above the journaled commit")
	require.LessOrEqual(t, hard.GetCommit(), last, "journaled commit above the last journaled entry")
}

func earlyRecoverySnapshot(t *testing.T, ctx context.Context, group *Group) []string {
	t.Helper()
	data, err := group.MachineSnapshot(ctx)
	require.NoError(t, err)
	var entries []string
	require.NoError(t, json.Unmarshal(data, &entries))
	return entries
}

func earlyRecoveryReopen(t *testing.T, dir string, id uint64, snapshotEntries uint64) *Group {
	t.Helper()
	node := openTestJournalGroupNode(t, dir, nil)
	return openTestJournalGroup(t, node, Config{
		ID: id, GroupID: 11, Dir: filepath.Join(dir, "group-11"), Machine: &testMachine{},
		TickInterval: -1, DeferJournalCommit: true, SnapshotEntries: snapshotEntries,
		Send: func(*pb.Message) error { return nil },
	})
}

// earlyRecoveryExpectOnlyConfirmed checks a crash image cut between the
// confirmed entry's append and the commit record that follows it.
func earlyRecoveryExpectOnlyConfirmed(t *testing.T, ctx context.Context, image *Group, confirmed uint64, want string) {
	t.Helper()
	require.Less(t, image.Status().Commit, confirmed, "the commit record must trail the confirmed entry")
	last, err := image.store.LastIndex()
	require.NoError(t, err)
	require.GreaterOrEqual(t, last, confirmed, "the confirmed entry must be on disk")
	queried := false
	_, err = image.Read(ctx, func(Machine) ([]byte, error) {
		queried = true
		return nil, nil
	})
	require.ErrorIs(t, err, ErrNotLeader)
	require.False(t, queried, "restart must not serve a read before a new-term election")
	require.NoError(t, image.Campaign(ctx))
	require.JSONEq(t, want, string(func() []byte {
		data, err := image.MachineSnapshot(ctx)
		require.NoError(t, err)
		return data
	}()), "the confirmed entry is applied exactly once and the held entry is absent")
}

func TestEarlyApplyRecoveryCrashBeforeCommitRecord(t *testing.T) {
	t.Run("strict", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		gate := &journalGroupSyncGate{started: make(chan struct{}, 64), release: make(chan struct{}, 1)}
		defer close(gate.release)
		file := &journalCommitFenceFile{gate: gate}
		node := openTestJournalGroupNode(t, t.TempDir(), func(underlying *os.File) journalFile {
			file.File, gate.File = underlying, underlying
			return file
		})
		group := openTestJournalGroup(t, node, Config{
			ID: 1, GroupID: 11, Dir: filepath.Join(node.dir, "group-11"),
			Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true,
		})
		require.NoError(t, group.Campaign(ctx))
		require.NoError(t, waitTestLocalWrites(ctx, group))
		confirmed := group.Status().Commit + 1

		gate.enabled.Store(true)
		a := proposeJournalGroup(ctx, group, "a")
		earlyRecoveryAwait(t, ctx, gate.started, "the first append's fence")
		b := proposeJournalGroup(ctx, group, "b")
		earlyRecoveryWaitBuffered(t, group, 1)
		gate.release <- struct{}{}
		earlyRecoveryAwait(t, ctx, gate.started, "the second append's fence")

		got, arrived := earlyRecoveryReply(t, a, `"a"`, group)
		if arrived {
			require.NoError(t, got.err)
			require.Equal(t, []byte("applied a"), got.body)
		}
		select {
		case early := <-b:
			t.Fatalf("the held entry was answered: %+v", early)
		default:
		}

		image := openJournalCommitCrashImage(t, group, file)
		earlyRecoveryExpectOnlyConfirmed(t, ctx, image, confirmed, `["a"]`)

		gate.enabled.Store(false)
		gate.release <- struct{}{}
		if !arrived {
			got = awaitTestReadResult(t, ctx, a)
			require.NoError(t, got.err)
			require.Equal(t, []byte("applied a"), got.body)
		}
		got = awaitTestReadResult(t, ctx, b)
		require.NoError(t, got.err)
		require.Equal(t, []byte("applied b"), got.body)
		require.JSONEq(t, `["a","b"]`, string(func() []byte {
			data, err := group.MachineSnapshot(ctx)
			require.NoError(t, err)
			return data
		}()))
	})

	t.Run("process", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		dir := t.TempDir()
		disk := &testJournalDisk{}
		node, err := openSegmentedGroupNode(dir, true, false, journalServingExtentBytes, journalGroupMaxFileBytes, nil, journalSegmentHooks{writeAt: disk.writeAt})
		require.NoError(t, err)
		disk.node = node
		node.writer.durability = &journalDurability{}
		t.Cleanup(func() { _ = node.close() })
		group := openTestJournalGroup(t, node, Config{
			ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1},
			Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true, ProcessDurability: true,
		})
		require.NoError(t, group.Campaign(ctx))
		require.NoError(t, waitTestLocalWrites(ctx, group))
		confirmed := group.Status().Commit + 1

		first := &testJournalWriteGate{entered: make(chan struct{}), released: make(chan struct{})}
		second := &testJournalWriteGate{entered: make(chan struct{}), released: make(chan struct{})}
		var releaseSecond sync.Once
		t.Cleanup(func() {
			disk.gate.Store(nil)
			releaseSecond.Do(func() { close(second.released) })
		})
		disk.gate.Store(first)
		a := proposeJournalGroup(ctx, group, "a")
		earlyRecoveryAwait(t, ctx, first.entered, "the first kernel write")
		b := proposeJournalGroup(ctx, group, "b")
		earlyRecoveryWaitBuffered(t, group, 1)
		// Arm the second gate before the first write returns, so the next
		// append cannot slip through.
		disk.gate.Store(second)
		close(first.released)
		earlyRecoveryAwait(t, ctx, second.entered, "the second kernel write")

		got, arrived := earlyRecoveryReply(t, a, `"a"`, group)
		if arrived {
			require.NoError(t, got.err)
			require.Equal(t, []byte("applied a"), got.body)
		}
		select {
		case early := <-b:
			t.Fatalf("the held entry was answered: %+v", early)
		default:
		}

		// Copy the live kernel image while the second write is held.
		crashDir := t.TempDir()
		files, err := os.ReadDir(dir)
		require.NoError(t, err)
		for _, entry := range files {
			if entry.IsDir() || entry.Name() == journalSegmentLockName {
				continue
			}
			data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(crashDir, entry.Name()), data, 0600))
		}
		recoveredStore, err := openSegmentedGroupNode(crashDir, false, false, journalServingExtentBytes, journalGroupMaxFileBytes, nil, journalSegmentHooks{})
		require.NoError(t, err)
		recoveredStore.writer.durability = &journalDurability{}
		recovered := &NodeJournal{store: recoveredStore}
		t.Cleanup(func() { _ = recovered.Close() })
		image, err := recovered.OpenGroup(Config{
			ID: 1, GroupID: 11, Dir: crashDir, Machine: &testMachine{}, TickInterval: -1,
			DeferJournalCommit: true, ProcessDurability: true,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = image.Close() })
		earlyRecoveryExpectOnlyConfirmed(t, ctx, image, confirmed, `["a"]`)

		disk.gate.Store(nil)
		releaseSecond.Do(func() { close(second.released) })
		if !arrived {
			got = awaitTestReadResult(t, ctx, a)
			require.NoError(t, got.err)
			require.Equal(t, []byte("applied a"), got.body)
		}
		got = awaitTestReadResult(t, ctx, b)
		require.NoError(t, got.err)
		require.Equal(t, []byte("applied b"), got.body)
	})
}

// earlyRecoveryStep releases every held journal fence until done has fired
// and the writer is idle. onHeld sees each fence before it is released.
func earlyRecoveryStep(t *testing.T, ctx context.Context, group *Group, gate *journalGroupSyncGate, done <-chan struct{}, onHeld func(held int)) int {
	t.Helper()
	gate.enabled.Store(true)
	var quiet chan struct{}
	pending, held := done, 0
	for pending != nil || quiet != nil {
		select {
		case <-gate.started:
			held++
			onHeld(held)
			gate.release <- struct{}{}
		case <-pending:
			pending = nil
			quiet = make(chan struct{})
			go func(quiet chan struct{}) {
				_ = waitTestLocalWrites(ctx, group)
				close(quiet)
			}(quiet)
		case <-quiet:
			quiet = nil
		case <-ctx.Done():
			t.Fatal("the held journal fences never drained")
		}
	}
	gate.enabled.Store(false)
	return held
}

func earlyRecoveryPrefixOf(t *testing.T, prefix, full []string) {
	t.Helper()
	require.LessOrEqual(t, len(prefix), len(full))
	for i := range prefix {
		require.Equal(t, full[i], prefix[i], "an image must replay a prefix of the live history, each entry once")
	}
}

type earlyRecoveryCluster struct {
	*testCluster
	files map[uint64]*journalCommitFenceFile
	gate  *journalGroupSyncGate // gates voter 1's journal fence
	// pumpMu pauses delivery so followers sit idle while images are copied.
	pumpMu sync.Mutex
}

func openEarlyRecoveryCluster(t *testing.T, ctx context.Context, snapshotEntries uint64) *earlyRecoveryCluster {
	t.Helper()
	cluster := &earlyRecoveryCluster{
		testCluster: newTestCluster(t),
		files:       make(map[uint64]*journalCommitFenceFile),
		gate:        &journalGroupSyncGate{started: make(chan struct{}, 64), release: make(chan struct{}, 1)},
	}
	for _, id := range []uint64{1, 2, 3} {
		file := &journalCommitFenceFile{}
		if id == 1 {
			file.gate = cluster.gate
		}
		cluster.files[id] = file
		node := openTestJournalGroupNode(t, t.TempDir(), func(underlying *os.File) journalFile {
			file.File = underlying
			if id == 1 {
				cluster.gate.File = underlying
			}
			return file
		})
		cluster.groups[id] = openTestJournalGroup(t, node, Config{
			ID: id, GroupID: 11, Dir: filepath.Join(node.dir, "group-11"), Peers: []uint64{1, 2, 3},
			Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true, SnapshotEntries: snapshotEntries,
			Send: func(message *pb.Message) error { cluster.out <- message; return nil },
		})
	}
	require.NoError(t, cluster.groups[1].Campaign(ctx))
	cluster.drain()
	require.Equal(t, uint64(1), cluster.groups[1].Leader())
	return cluster
}

// pump delivers messages without waiting on the held voter, so a held fence
// on voter 1 never blocks the transport.
func (c *earlyRecoveryCluster) pump(t *testing.T, ctx context.Context) {
	t.Helper()
	pumpCtx, cancel := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case message := <-c.out:
				group := c.groups[message.GetTo()]
				if group == nil {
					continue
				}
				// The leader's Step can wait on a checkpoint fence that holds
				// its lock, so only follower deliveries take pumpMu.
				if message.GetTo() == 1 {
					_ = group.Step(pumpCtx, message)
					continue
				}
				c.pumpMu.Lock()
				_ = group.Step(pumpCtx, message)
				c.pumpMu.Unlock()
			case <-pumpCtx.Done():
				return
			}
		}
	}()
	t.Cleanup(func() { cancel(); <-stopped })
}

func TestEarlyApplyRecoveryKillDuringCheckpoint(t *testing.T) {
	const proposals = 8
	propose := func(ctx context.Context, group *Group, confirmed *atomic.Int64, failed chan<- error) {
		for i := range proposals {
			if _, err := group.Propose(ctx, fmt.Appendf(nil, "k%02d", i)); err != nil {
				failed <- err
				return
			}
			confirmed.Add(1)
		}
		failed <- nil
	}

	t.Run("1node", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		gate := &journalGroupSyncGate{started: make(chan struct{}, 64), release: make(chan struct{}, 1)}
		defer close(gate.release)
		file := &journalCommitFenceFile{gate: gate}
		node := openTestJournalGroupNode(t, t.TempDir(), func(underlying *os.File) journalFile {
			file.File, gate.File = underlying, underlying
			return file
		})
		group := openTestJournalGroup(t, node, Config{
			ID: 1, GroupID: 11, Dir: filepath.Join(node.dir, "group-11"), Peers: []uint64{1},
			Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true, SnapshotEntries: 2,
		})
		require.NoError(t, group.Campaign(ctx))
		require.NoError(t, waitTestLocalWrites(ctx, group))

		type cut struct {
			dir       string
			confirmed int
		}
		var cuts []cut
		var confirmed atomic.Int64
		failed := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			propose(ctx, group, &confirmed, failed)
			close(done)
		}()
		held := earlyRecoveryStep(t, ctx, group, gate, done, func(int) {
			before := int(confirmed.Load())
			cuts = append(cuts, cut{dir: captureJournalQuorumPrefix(t, file), confirmed: before})
		})
		require.NoError(t, <-failed)
		require.GreaterOrEqual(t, held, 4, "the run must cross several commit and checkpoint fences")
		live := earlyRecoverySnapshot(t, ctx, group)
		require.Len(t, live, proposals)

		checkpointed := 0
		for _, c := range cuts {
			image := earlyRecoveryReopen(t, c.dir, 1, 2)
			earlyRecoveryRequireReplayable(t, image)
			first, err := image.store.FirstIndex()
			require.NoError(t, err)
			if first > 1 {
				checkpointed++
			}
			require.NoError(t, image.Campaign(ctx))
			got := earlyRecoverySnapshot(t, ctx, image)
			require.GreaterOrEqual(t, len(got), c.confirmed, "a confirmed entry was lost")
			earlyRecoveryPrefixOf(t, got, live)
		}
		require.Positive(t, checkpointed, "some image must carry a checkpoint record")
	})

	t.Run("3node", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		cluster := openEarlyRecoveryCluster(t, ctx, 2)
		defer close(cluster.gate.release)
		leader := cluster.groups[1]
		cluster.pump(t, ctx)
		require.NoError(t, waitTestLocalWrites(ctx, leader))

		type cut struct {
			confirmed int
			images    map[uint64]string
		}
		var cuts []cut
		var confirmed atomic.Int64
		failed := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			propose(ctx, leader, &confirmed, failed)
			close(done)
		}()
		held := earlyRecoveryStep(t, ctx, leader, cluster.gate, done, func(int) {
			before := int(confirmed.Load())
			images := make(map[uint64]string)
			cluster.pumpMu.Lock()
			for _, id := range []uint64{2, 3} {
				require.NoError(t, waitTestLocalWrites(ctx, cluster.groups[id]))
			}
			for id, file := range cluster.files {
				images[id] = captureJournalQuorumPrefix(t, file)
			}
			cluster.pumpMu.Unlock()
			cuts = append(cuts, cut{confirmed: before, images: images})
		})
		require.NoError(t, <-failed)
		require.GreaterOrEqual(t, held, 4, "the run must cross several commit and checkpoint fences")
		live := earlyRecoverySnapshot(t, ctx, leader)
		require.Len(t, live, proposals)

		checkpointed := 0
		for _, c := range cuts {
			restarted := newTestCluster(t)
			var campaigner, best uint64
			for _, id := range []uint64{1, 2, 3} {
				node := openTestJournalGroupNode(t, c.images[id], nil)
				group := openJournalQuorumMember(t, restarted, node, id, nil)
				earlyRecoveryRequireReplayable(t, group)
				if id == 1 {
					first, err := group.store.FirstIndex()
					require.NoError(t, err)
					if first > 1 {
						checkpointed++
					}
				}
				last, err := group.store.LastIndex()
				require.NoError(t, err)
				if last > best {
					best, campaigner = last, id
				}
			}
			require.NoError(t, restarted.groups[campaigner].Campaign(ctx))
			restarted.drain()
			require.Equal(t, campaigner, restarted.groups[campaigner].Leader())
			reference := earlyRecoverySnapshot(t, ctx, restarted.groups[campaigner])
			require.GreaterOrEqual(t, len(reference), c.confirmed, "a confirmed entry was lost")
			earlyRecoveryPrefixOf(t, reference, live)
			for _, id := range []uint64{1, 2, 3} {
				require.Equal(t, reference, earlyRecoverySnapshot(t, ctx, restarted.groups[id]), "voter %d diverged after the restart", id)
			}
		}
		require.Positive(t, checkpointed, "some leader image must carry a checkpoint record")
	})
}

type earlyRecoveryNet struct {
	out  <-chan *pb.Message
	held []*pb.Message
}

// find returns the first matching message, parking every other message
// so none is delivered by accident.
func (n *earlyRecoveryNet) find(t *testing.T, ctx context.Context, matches func(*pb.Message) bool) *pb.Message {
	t.Helper()
	for i, message := range n.held {
		if matches(message) {
			n.held = append(n.held[:i], n.held[i+1:]...)
			return message
		}
	}
	for {
		select {
		case message := <-n.out:
			if matches(message) {
				return message
			}
			n.held = append(n.held, message)
		case <-ctx.Done():
			t.Fatal("the expected Raft message was never emitted")
		}
	}
}

func earlyRecoveryCarries(message *pb.Message, to uint64, data string) bool {
	if message.GetType() != pb.MsgApp || message.GetFrom() != 1 || message.GetTo() != to {
		return false
	}
	for _, entry := range message.GetEntries() {
		if len(entry.GetData()) >= len(key{}) && bytes.Equal(entry.GetData()[len(key{}):], []byte(data)) {
			return true
		}
	}
	return false
}

func TestEarlyApplyRecoveryLeaderChangeAfterAheadReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cluster := openEarlyRecoveryCluster(t, ctx, 0)
	defer close(cluster.gate.release)
	leader, gate := cluster.groups[1], cluster.gate
	net := &earlyRecoveryNet{out: cluster.out}

	e1 := proposeJournalGroup(ctx, leader, "e1")
	toSecond := net.find(t, ctx, func(m *pb.Message) bool { return earlyRecoveryCarries(m, 2, "e1") })
	toThird := net.find(t, ctx, func(m *pb.Message) bool { return earlyRecoveryCarries(m, 3, "e1") })
	require.NoError(t, waitTestLocalWrites(ctx, leader))
	fiveNodeIndex := toSecond.GetEntries()[len(toSecond.GetEntries())-1].GetIndex()
	fiveNodeTerm := toSecond.GetEntries()[len(toSecond.GetEntries())-1].GetTerm()

	gate.enabled.Store(true)
	e2 := proposeJournalGroup(ctx, leader, "e2")
	earlyRecoveryAwait(t, ctx, gate.started, "the leader's second append fence")

	require.NoError(t, cluster.groups[2].Step(ctx, toSecond))
	require.NoError(t, waitTestLocalWrites(ctx, cluster.groups[2]))
	ack := net.find(t, ctx, func(m *pb.Message) bool {
		return m.GetType() == pb.MsgAppResp && m.GetFrom() == 2 && m.GetTo() == 1 && !m.GetReject() && m.GetIndex() == fiveNodeIndex
	})
	require.NoError(t, leader.Step(ctx, ack))

	got, arrived := earlyRecoveryReply(t, e1, `"e1"`, leader)
	if arrived {
		require.NoError(t, got.err)
		require.Equal(t, []byte("applied e1"), got.body)
		require.GreaterOrEqual(t, leader.Status().Applied, fiveNodeIndex)
	}
	select {
	case early := <-e2:
		t.Fatalf("the uncommitted entry was answered: %+v", early)
	default:
	}

	image := captureJournalQuorumPrefix(t, cluster.files[1])
	gate.enabled.Store(false)
	gate.release <- struct{}{}
	if !arrived {
		got = awaitTestReadResult(t, ctx, e1)
		require.NoError(t, got.err)
		require.Equal(t, []byte("applied e1"), got.body)
	}
	require.NoError(t, leader.Close())
	delete(cluster.groups, 1)
	<-e2
	require.NoError(t, cluster.groups[3].Step(ctx, toThird))
	require.NoError(t, waitTestLocalWrites(ctx, cluster.groups[3]))
	require.NoError(t, waitTestLocalWrites(ctx, cluster.groups[2]))
	for len(cluster.out) > 0 {
		<-cluster.out
	}
	net.held = nil

	// Voter 3 still honors the deposed leader's lease until its election
	// timeout passes.
	for range 10 {
		require.NoError(t, cluster.groups[3].Tick(ctx))
	}
	for len(cluster.out) > 0 {
		<-cluster.out
	}

	// Voters 2 and 3 replace the leader. The new leader must commit e1 in a
	// later term and apply it once, without the deposed leader's e2.
	require.NoError(t, cluster.groups[2].Campaign(ctx))
	cluster.drain()
	successor := cluster.groups[2]
	require.Equal(t, uint64(2), successor.Leader())
	require.Greater(t, successor.Status().Term, fiveNodeTerm)
	require.Eventually(t, func() bool { return successor.Status().Applied >= fiveNodeIndex }, 2*time.Second, time.Millisecond)
	require.Equal(t, []string{"e1"}, earlyRecoverySnapshot(t, ctx, successor))

	node := openTestJournalGroupNode(t, image, nil)
	old := openJournalQuorumMember(t, cluster.testCluster, node, 1, nil)
	require.Less(t, old.Status().Commit, fiveNodeIndex, "the deposed leader's image must trail its confirmed entry")
	// The successor's first append to voter 1 was dropped, so its probe is
	// paused until a heartbeat round trip reopens it.
	require.NoError(t, cluster.commit(func() error {
		_, err := successor.Propose(ctx, []byte("e3"))
		return err
	}))
	for range 20 {
		if old.Status().Applied >= successor.Status().Applied {
			break
		}
		require.NoError(t, successor.Tick(ctx))
		cluster.drain()
	}
	for id, group := range cluster.groups {
		require.Equal(t, []string{"e1", "e3"}, earlyRecoverySnapshot(t, ctx, group), "voter %d", id)
	}
}

func TestEarlyApplyRecoveryImagesStayReplayable(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	cluster := openEarlyRecoveryCluster(t, ctx, 8)
	defer close(cluster.gate.release)
	leader := cluster.groups[1]
	cluster.pump(t, ctx)
	require.NoError(t, waitTestLocalWrites(ctx, leader))
	rng := rand.New(rand.NewPCG(22, 0xc21))

	check := func() {
		image := earlyRecoveryReopen(t, captureJournalQuorumPrefix(t, cluster.files[1]), 1, 8)
		earlyRecoveryRequireReplayable(t, image)
	}
	var want []string
	for i := 1; i <= 300; i++ {
		data := fmt.Sprintf("p%03d", i)
		want = append(want, data)
		checkpoint := i%50 == 0
		if !checkpoint && rng.IntN(3) != 0 {
			_, err := leader.Propose(ctx, []byte(data))
			require.NoError(t, err)
			continue
		}
		var err error
		done := make(chan struct{})
		go func() {
			_, err = leader.Propose(ctx, []byte(data))
			close(done)
		}()
		captured := false
		earlyRecoveryStep(t, ctx, leader, cluster.gate, done, func(int) {
			if checkpoint && !captured {
				captured = true
				check()
			}
		})
		require.NoError(t, err)
		if checkpoint {
			check()
		}
	}
	require.Equal(t, want, earlyRecoverySnapshot(t, ctx, leader))
}
