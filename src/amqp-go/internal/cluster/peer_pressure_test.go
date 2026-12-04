package cluster

import (
	"context"
	"encoding/base64"
	"errors"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

const miB = int64(1 << 20)

func pressuredStatus(room, k int64) peerStatus {
	return peerStatus{pressured: true, room: room, k: k}
}

// grants counts how many bounded commands of n bytes the table admits into a
// group of self and peer before it refuses.
func grants(t *peerPressureTable, members []uint64, n int64, now time.Time) int {
	count := 0
	for count < 1000 && t.debit(members, 1, n, 4*miB, now) {
		count++
	}
	return count
}

func TestPressureStatusEncoding(t *testing.T) {
	b := encodePressureStatus(true, true, -5*miB, 3)
	require.Len(t, b, pressureStatusBytes)
	s, ok := decodePressureStatus(b)
	require.True(t, ok)
	require.Equal(t, pressuredStatus(-5*miB, 3), s)

	s, ok = decodePressureStatus(encodePressureStatus(false, true, 7, 1))
	require.True(t, ok)
	require.False(t, s.pressured)
	s, ok = decodePressureStatus(encodePressureStatus(true, false, 7, 1))
	require.True(t, ok)
	require.False(t, s.pressured, "pressure without a quota is not a pressure signal")

	require.EqualValues(t, 1, encodePressureStatus(false, true, 0, 0)[9], "k is at least 1")
	require.EqualValues(t, 255, encodePressureStatus(false, true, 0, 1000)[9], "k saturates")
	for _, bad := range [][]byte{nil, b[:9], append(append([]byte{}, b...), 0), append(append([]byte{}, b[:9]...), 0)} {
		_, ok = decodePressureStatus(bad)
		require.False(t, ok, "%d bytes", len(bad))
	}
}

func TestAdmitBoundedDebitsStaleRoom(t *testing.T) {
	now := time.Now()
	var table peerPressureTable
	table.peer(2).record(pressuredStatus(16*miB, 1), 0, now)
	table.refresh(now)
	require.EqualValues(t, 1, table.pressuredPeers.Load())
	require.Equal(t, 12, grants(&table, []uint64{1, 2}, miB, now), "16 MiB less the 4 MiB slack, one beacon, 1 MiB at a time")
	require.EqualValues(t, 12*miB, table.peer(2).debited.Load())
	pressured, room := table.pressure([]uint64{1, 2}, 1, 4*miB, now)
	require.True(t, pressured)
	require.EqualValues(t, 0, room, "the 12 MiB share is spent")

	table.peer(2).record(pressuredStatus(16*miB, 1), table.peer(2).debited.Load(), now)
	_, least := table.pressure([]uint64{1, 2}, 1, 4*miB, now)
	require.EqualValues(t, 12*miB, least, "a fresh beacon already counts what was debited before its batch was sent")
	require.Equal(t, 12, grants(&table, []uint64{1, 2}, miB, now))
}

func TestAdmitBoundedSplitsRoomByLeaders(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		k      int64
		grants int
	}{{1, 12}, {2, 6}, {3, 4}, {4, 3}} {
		var table peerPressureTable
		table.peer(2).record(pressuredStatus(16*miB, tc.k), 0, now)
		table.refresh(now)
		require.Equal(t, tc.grants, grants(&table, []uint64{1, 2}, miB, now), "k=%d", tc.k)
	}
}

func TestAdmitBoundedSlackIsSplitOnce(t *testing.T) {
	now := time.Now()
	var table peerPressureTable
	table.peer(2).record(pressuredStatus(12*miB, 3), 0, now)
	table.refresh(now)
	require.True(t, table.debit([]uint64{1, 2}, 1, 33<<10, 4*miB, now), "(12 MiB - 4 MiB slack)/3 = 2.67 MiB fits 33 KiB")
	require.False(t, table.debit([]uint64{1, 2}, 1, 3*miB, 4*miB, now), "but not 3 MiB")
	_, room := table.pressure([]uint64{1, 2}, 1, 4*miB, now)
	require.Greater(t, room, int64(2*miB), "the room the hook reports already has the slack taken out")

	var tight peerPressureTable
	tight.peer(2).record(pressuredStatus(2*miB, 3), 0, now)
	tight.refresh(now)
	require.False(t, tight.debit([]uint64{1, 2}, 1, 1, 4*miB, now), "room below the slack admits nothing, not even 1 byte")
	tight.peer(2).record(pressuredStatus(-7*miB, 3), 0, now)
	require.False(t, tight.debit([]uint64{1, 2}, 1, 1, 4*miB, now), "a negative room admits nothing")
	_, room = tight.pressure([]uint64{1, 2}, 1, 4*miB, now)
	require.Zero(t, room, "a negative room has a zero share, never a positive or a deeper negative one")
}

func TestAdmitBoundedLeadersNeverExceedRoomLessSlack(t *testing.T) {
	now := time.Now()
	const slack = 4 * miB
	for k := int64(1); k <= 8; k++ {
		for _, room := range []int64{-miB, 0, slack - 1, slack, slack + miB, 12 * miB, 16*miB + 123, 1 << 30} {
			for _, n := range []int64{4 << 10, 100 << 10, miB} {
				var granted int64
				for leader := uint64(0); leader < uint64(k); leader++ {
					var table peerPressureTable
					self := 10 + leader
					table.peer(2).record(pressuredStatus(room, k), 0, now)
					table.refresh(now)
					var mine int64
					for mine < 2<<30 && table.debit([]uint64{self, 2}, self, n, slack, now) {
						mine += n
					}
					want := max(room-slack, 0) / k / n * n
					require.Equal(t, want, mine, "k=%d room=%d n=%d: a leader gets exactly its share", k, room, n)
					granted += mine
				}
				require.LessOrEqual(t, granted, max(room-slack, 0), "k=%d room=%d n=%d", k, room, n)
			}
		}
	}
}

func TestAdmitBoundedEveryPressuredMemberMustFit(t *testing.T) {
	now := time.Now()
	var table peerPressureTable
	table.peer(2).record(pressuredStatus(100*miB, 1), 0, now)
	table.peer(3).record(pressuredStatus(6*miB, 1), 0, now)
	table.peer(4).record(peerStatus{room: -miB, k: 1}, 0, now) // not pressured: ignored
	table.refresh(now)
	require.EqualValues(t, 2, table.pressuredPeers.Load())
	require.Equal(t, 2, grants(&table, []uint64{1, 2, 3, 4}, miB, now), "the tightest member decides")
	require.EqualValues(t, 2*miB, table.peer(2).debited.Load(), "every member is charged, pressured or not")
	require.EqualValues(t, 2*miB, table.peer(4).debited.Load())
	require.EqualValues(t, 0, table.peer(1).debited.Load(), "self is never charged")
}

func TestPeerStatusAgesOut(t *testing.T) {
	now := time.Now()
	var table peerPressureTable
	p := table.peer(2)
	p.record(pressuredStatus(miB, 1), 0, now)
	table.refresh(now.Add(pressureFresh))
	require.EqualValues(t, 1, table.pressuredPeers.Load(), "2 s old still counts")
	table.refresh(now.Add(pressureFresh + time.Millisecond))
	require.Zero(t, table.pressuredPeers.Load(), "older than 2 s is ignored")
	pressured, room := table.pressure([]uint64{1, 2}, 1, 4*miB, now.Add(10*time.Second))
	require.False(t, pressured)
	require.EqualValues(t, int64(math.MaxInt64), room)

	table.pressuredPeers.Store(1) // a stale counter must not outlive the status
	pressured, _ = table.pressure([]uint64{1, 2}, 1, 4*miB, now.Add(10*time.Second))
	require.False(t, pressured, "pressure() checks age itself")
	require.True(t, table.debit([]uint64{1, 2}, 1, 100*miB, 4*miB, now.Add(10*time.Second)), "a silent peer stops blocking bounded admission too")

	p.record(pressuredStatus(miB, 1), 0, now.Add(11*time.Second))
	table.refresh(now.Add(11 * time.Second))
	require.EqualValues(t, 1, table.pressuredPeers.Load())
	p.record(peerStatus{room: miB, k: 1}, 0, now.Add(12*time.Second))
	table.refresh(now.Add(12 * time.Second))
	require.Zero(t, table.pressuredPeers.Load(), "the next not-pressured status clears it")
}

func TestPeerStatusOlderBatchDoesNotOverwriteNewer(t *testing.T) {
	now := time.Now()
	var table peerPressureTable
	p := table.peer(2)
	p.record(pressuredStatus(miB, 1), 50, now)
	p.record(peerStatus{room: 99 * miB, k: 1}, 10, now.Add(time.Millisecond))
	_, ok := p.room(now, 0)
	require.True(t, ok, "the answer to an older send is dropped")
}

func TestPeerPressureFastPath(t *testing.T) {
	var table peerPressureTable
	pressured, room := table.pressure([]uint64{1, 2}, 1, 4*miB, time.Now())
	require.False(t, pressured)
	require.EqualValues(t, int64(math.MaxInt64), room)
	require.True(t, table.debit([]uint64{1, 2}, 1, miB, 4*miB, time.Now()), "no pressured peer: granted")
	require.EqualValues(t, miB, table.peer(2).debited.Load())
}

type statusHandler struct {
	routingPeer
	status []byte
	fail   bool
}

func (h *statusHandler) Raft(context.Context, uint64, []*raftpb.Message) error {
	if h.fail {
		return errors.New("refused")
	}
	return nil
}
func (h *statusHandler) PressureStatus() []byte              { return h.status }
func (h *statusHandler) RaftStreamOpen(uint64, uint64) error { return nil }
func (h *statusHandler) RaftStream(ctx context.Context, _, group uint64, messages []*raftpb.Message) error {
	return h.Raft(ctx, group, messages)
}

func TestPeerStatusRoundTrip(t *testing.T) {
	cfg := clusterwire.Config{
		Listen: "127.0.0.1:0", ClusterID: "peer-pressure", AllowInsecure: true, Timeout: 5 * time.Second,
		Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
	}
	handler := &statusHandler{status: encodePressureStatus(true, true, 16*miB, 2)}
	server, err := clusterwire.NewServer(cfg, handler)
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, server.Close(ctx))
	})
	client, err := clusterwire.NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	addr := server.Addr().String()
	batch := []*raftpb.Message{{Type: raftpb.MsgSnap.Enum(), From: new(uint64(1)), To: new(uint64(2))}}
	ctx := t.Context()

	body, err := client.RaftStatus(ctx, addr, 1, batch)
	require.NoError(t, err)
	status, ok := decodePressureStatus(body)
	require.True(t, ok)
	require.Equal(t, pressuredStatus(16*miB, 2), peerStatus{pressured: status.pressured, room: status.room, k: status.k})
	require.NoError(t, client.Raft(ctx, addr, 1, batch), "Raft keeps its error-only shape")

	var table peerPressureTable
	now := time.Now()
	table.peer(2).record(status, 0, now)
	table.refresh(now)
	pressured, room := table.pressure([]uint64{1, 2}, 1, 4*miB, now)
	require.True(t, pressured)
	require.EqualValues(t, 6*miB, room, "(16 MiB - 4 MiB slack) shared by k=2")
	table.refresh(now.Add(2*time.Second + time.Millisecond))
	require.Zero(t, table.pressuredPeers.Load(), "and it expires after 2 s")

	handler.fail = true
	body, err = client.RaftStatus(ctx, addr, 1, batch)
	require.Error(t, err)
	require.Empty(t, body, "a failed batch carries no status")

	handler.fail, handler.status = false, nil
	body, err = client.RaftStatus(ctx, addr, 1, batch)
	require.NoError(t, err)
	require.Empty(t, body)
	_, ok = decodePressureStatus(body)
	require.False(t, ok)
}

type nopMachine struct{}

func (nopMachine) Apply([]byte) []byte       { return nil }
func (nopMachine) Snapshot() ([]byte, error) { return []byte("s"), nil }
func (nopMachine) Restore([]byte) error      { return nil }

func TestPeerPressureUsesPlacementMembers(t *testing.T) {
	dir := t.TempDir()
	journal, err := clusterraft.OpenNodeJournal(filepath.Join(dir, "journal"), true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = journal.Close() })
	node := &Node{cfg: Config{Peer: Peer{ID: 1}}, journal: journal, groups: map[uint64]*clusterraft.Group{}}
	for id, peers := range map[uint64][]uint64{1: {1, 2, 3}, 2: {1, 3, 4}} {
		g, err := journal.OpenGroup(clusterraft.Config{
			ID: 1, GroupID: id, Dir: filepath.Join(dir, "g", string(rune('a'+id))), Peers: peers,
			Machine: nopMachine{}, TickInterval: -1,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = g.Close() })
		node.groups[id] = g
	}
	require.Equal(t, []uint64{1, 2, 3}, node.voters(1))
	require.Nil(t, node.voters(9), "an unopened group has no members")

	now := time.Now()
	node.pressure.peer(2).record(pressuredStatus(8*miB, 1), 0, now)
	node.pressure.refresh(time.Now())
	one, debit1 := node.peerPressure(1)
	two, debit2 := node.peerPressure(2)

	pressured, room := one()
	require.True(t, pressured, "shard 1 has the pressured node as a voter")
	require.LessOrEqual(t, room, 8*miB)
	pressured, room = two()
	require.False(t, pressured, "shard 2 does not")
	require.EqualValues(t, int64(math.MaxInt64), room)

	require.False(t, debit1(5*miB, 4*miB), "8 MiB less 4 MiB slack cannot take 5 MiB")
	require.True(t, debit2(5*miB, 4*miB), "shard 2 is not held back by node 2")
	require.EqualValues(t, 0, node.pressure.peer(2).debited.Load(), "node 2 is not charged for shard 2")
	require.EqualValues(t, 5*miB, node.pressure.peer(3).debited.Load())
	require.True(t, debit1(miB, 4*miB))

	none, _ := node.peerPressure(catalogID)
	require.Nil(t, none, "the catalog group has no admission hooks")

	node.pressure.peers[2].record(peerStatus{room: miB, k: 1}, 100*miB, time.Now())
	node.pressure.refresh(time.Now())
	pressured, _ = one()
	require.False(t, pressured)
}

func TestNodePressureStatus(t *testing.T) {
	require.Nil(t, (&Node{}).PressureStatus(), "no journal, no beacon")
	journal, err := clusterraft.OpenNodeJournal(filepath.Join(t.TempDir(), "j"), true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = journal.Close() })
	node := &Node{journal: journal}
	status, ok := decodePressureStatus(node.PressureStatus())
	require.True(t, ok)
	require.False(t, status.pressured)
	require.EqualValues(t, 1, status.k, "k is at least 1 before any leader is known")
	node.pressure.leaders.Store(3)
	status, _ = decodePressureStatus(node.PressureStatus())
	require.EqualValues(t, 3, status.k)
	require.Positive(t, status.room)
	require.EqualValues(t, 1, (&Node{groups: map[uint64]*clusterraft.Group{}}).leaderNodes())
}

func TestNodePublishWindowRoomSplitsTheJournalRoomAmongVoters(t *testing.T) {
	require.EqualValues(t, int64(math.MaxInt64), (&Node{}).PublishWindowRoom(), "no journal, no limit")
	journal, err := clusterraft.OpenNodeJournal(filepath.Join(t.TempDir(), "j"), true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = journal.Close() })
	node := &Node{journal: journal}
	room := journal.PublishRoom()
	require.Positive(t, room)
	require.Equal(t, room, node.PublishWindowRoom(), "voters count as one before they are known")
	node.pressure.voters.Store(3)
	require.Equal(t, room/3, node.PublishWindowRoom(), "each voter's connections get an even share")
	require.EqualValues(t, 1, (&Node{groups: map[uint64]*clusterraft.Group{}}).voterNodes())
}

func TestActivationHandlerForwardsPressureStatus(t *testing.T) {
	journal, err := clusterraft.OpenNodeJournal(filepath.Join(t.TempDir(), "j"), true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = journal.Close() })
	h := &activationHandler{node: &Node{journal: journal}}
	_, ok := decodePressureStatus(h.PressureStatus())
	require.True(t, ok)
}

func TestSendLoopRecordsPeerStatus(t *testing.T) {
	cfg := clusterwire.Config{
		Listen: "127.0.0.1:0", ClusterID: "send-loop-pressure", AllowInsecure: true, Timeout: 5 * time.Second,
		Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
	}
	server, err := clusterwire.NewServer(cfg, &statusHandler{status: encodePressureStatus(true, true, 12*miB, 3)})
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, server.Close(ctx))
	})
	client, err := clusterwire.NewClient(cfg)
	require.NoError(t, err)
	nodeCtx, stop := context.WithCancel(t.Context())
	const target = 2
	node := &Node{client: client, ctx: nodeCtx, cancel: stop, lanes: make(map[uint64][raftDataLanes + 1]chan packet)}
	node.current.Store(&view{Nodes: []Peer{{1, "127.0.0.1:1"}, {target, server.Addr().String()}}})
	t.Cleanup(func() { require.NoError(t, node.Close()) })

	node.pressure.peer(target).debited.Store(7 * miB)
	require.NoError(t, node.send(5, &raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(uint64(target)),
	}))
	require.Eventually(t, func() bool {
		node.pressure.refresh(time.Now())
		return node.pressure.pressuredPeers.Load() == 1
	}, 10*time.Second, 10*time.Millisecond, "the response status reaches the table")
	p := node.pressure.peer(target)
	p.mu.Lock()
	status := p.status
	p.mu.Unlock()
	require.EqualValues(t, 7*miB, status.base, "base is the debit total when the batch was sent")
	require.EqualValues(t, 3, status.k)
	room, ok := p.room(time.Now(), 0)
	require.True(t, ok)
	require.EqualValues(t, 4*miB, room, "12 MiB over 3 leaders, no slack, nothing debited since the send")
	p.debited.Add(miB)
	room, _ = p.room(time.Now(), 0)
	require.EqualValues(t, 3*miB, room)
}

func TestRecordPressuredRaisesPressureBeforeTheTick(t *testing.T) {
	now := time.Now()
	members := []uint64{1, 2}
	var table peerPressureTable
	table.peer(2).record(peerStatus{room: miB, k: 1}, 0, now)
	require.Zero(t, table.pressuredPeers.Load(), "a status that is not pressured raises nothing")
	table.peer(2).record(pressuredStatus(8*miB, 1), 0, now)
	require.EqualValues(t, 1, table.pressuredPeers.Load(), "a fresh pressured status is seen at once, no tick")
	pressured, room := table.pressure(members, 1, 4*miB, now)
	require.True(t, pressured)
	require.EqualValues(t, 4*miB, room)
	require.False(t, table.debit(members, 1, 5*miB, 4*miB, now), "and it refuses a body that doesn't fit")

	table.peer(3).record(pressuredStatus(8*miB, 1), 0, now)
	table.refresh(now)
	require.EqualValues(t, 2, table.pressuredPeers.Load())
	table.peer(4).record(pressuredStatus(8*miB, 1), 0, now)
	require.EqualValues(t, 2, table.pressuredPeers.Load(), "record only raises from 0, the tick owns the count")

	var older peerPressureTable
	older.peer(2).record(pressuredStatus(8*miB, 1), 50, now)
	older.refresh(now.Add(pressureFresh + time.Millisecond))
	require.Zero(t, older.pressuredPeers.Load())
	older.peer(2).record(pressuredStatus(8*miB, 1), 10, now.Add(pressureFresh+2*time.Millisecond))
	require.Zero(t, older.pressuredPeers.Load(), "the answer to an older send is dropped and raises nothing")

	table.refresh(now.Add(pressureFresh + time.Millisecond))
	require.Zero(t, table.pressuredPeers.Load(), "once the status ages out the tick lowers it")
	pressured, room = table.pressure(members, 1, 4*miB, now.Add(pressureFresh+time.Millisecond))
	require.False(t, pressured)
	require.EqualValues(t, int64(math.MaxInt64), room)
}

func TestRecordPressuredRacesRefresh(t *testing.T) {
	var table peerPressureTable
	for id := uint64(100); id < 400; id++ {
		table.peer(id) // a long count widens the window a lost raise needs
	}
	p := table.peer(2)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				table.refresh(time.Now())
			}
		}
	}()
	for i := range 2000 {
		now := time.Now()
		p.record(peerStatus{room: miB, k: 1}, int64(2*i), now)
		table.refresh(now)
		require.Zero(t, table.pressuredPeers.Load())
		p.record(pressuredStatus(miB, 1), int64(2*i+1), now)
		require.NotZero(t, table.pressuredPeers.Load(), "a concurrent tick never loses a fresh pressured status (round %d)", i)
	}
	close(stop)
	<-done
}

func TestPeerPressureVoterCountsAtOnceLearnerNever(t *testing.T) {
	dir := t.TempDir()
	journal, err := clusterraft.OpenNodeJournal(filepath.Join(dir, "journal"), true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = journal.Close() })
	node := &Node{cfg: Config{Peer: Peer{ID: 1}}, journal: journal, groups: map[uint64]*clusterraft.Group{}}
	g, err := journal.OpenGroup(clusterraft.Config{
		ID: 1, GroupID: 1, Dir: filepath.Join(dir, "g"), Peers: []uint64{1, 2},
		Machine: nopMachine{}, TickInterval: -1,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = g.Close() })
	node.groups[1] = g
	check, debit := node.peerPressure(1)
	now := time.Now()

	node.pressure.peer(3).record(pressuredStatus(miB, 1), 0, now) // node 3 is not a voter of group 1
	pressured, room := check()
	require.False(t, pressured, "a learner's pressure never counts")
	require.EqualValues(t, int64(math.MaxInt64), room)
	require.True(t, debit(2*miB, 4*miB), "and never holds back a body")

	node.pressure.peer(2).record(pressuredStatus(8*miB, 1), node.pressure.peer(2).debited.Load(), now)
	pressured, room = check()
	require.True(t, pressured, "a voter's pressure counts before the next tick")
	require.EqualValues(t, 4*miB, room)
	require.False(t, debit(5*miB, 4*miB), "and the body is refused")
}

func TestOpenSetsLeadersBeforeTheFirstTick(t *testing.T) {
	c := newQueueCluster(t, 1, 1, 0)
	node := c.start(0)
	require.EqualValues(t, 1, node.pressure.leaders.Load(), "k is known when the node starts serving, not 250 ms later")
}
