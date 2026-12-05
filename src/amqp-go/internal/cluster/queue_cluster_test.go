package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
)

// queueMachine is the real queue machine plus the JournalClass hook the
// server's ClusterMachine provides, so quota pressure admission applies.
type queueMachine struct{ *clusterqueue.Machine }

func (queueMachine) JournalClass(data []byte) clusterproposal.Class {
	return clusterqueue.JournalClass(data)
}

type queueCluster struct {
	t        *testing.T
	cfgs     []Config
	nodes    []*Node
	mu       sync.Mutex
	machines []*clusterqueue.Machine
}

// newQueueCluster builds size nodes over one data shard. The first seeds nodes
// are the original voters; the rest join through them.
func newQueueCluster(t *testing.T, size, seeds int, quota int64) *queueCluster {
	t.Helper()
	return newQueueClusterShards(t, size, seeds, quota, 1)
}

func newQueueClusterShards(t *testing.T, size, seeds int, quota int64, shards uint64) *queueCluster {
	t.Helper()
	token := make([]byte, 32)
	_, err := rand.Read(token)
	require.NoError(t, err)
	peers := make([]Peer, size)
	for i := range peers {
		peers[i] = Peer{ID: uint64(i + 1), Address: journalTestPeerAddress(t)}
	}
	c := &queueCluster{t: t, nodes: make([]*Node, size), machines: make([]*clusterqueue.Machine, size)}
	root := t.TempDir()
	for i, peer := range peers {
		cfg := Config{
			ClusterID: "queue-cluster", Peer: peer, Listen: peer.Address, Directory: filepath.Join(root, fmt.Sprint(peer.ID)),
			Seeds: peers[:seeds], Shards: shards, AllowInsecure: true, Token: base64.RawURLEncoding.EncodeToString(token),
			JournalQuotaBytes: quota,
		}
		cfg.NewMachine = func(uint64) clusterraft.Machine {
			m := &clusterqueue.Machine{}
			c.mu.Lock()
			c.machines[i] = m
			c.mu.Unlock()
			return queueMachine{m}
		}
		c.cfgs = append(c.cfgs, cfg)
		if i < seeds {
			require.NoError(t, Initialize(cfg))
		}
	}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.stop(i)
		}
	})
	return c
}

func (c *queueCluster) start(i int) *Node {
	c.t.Helper()
	n, err := Open(c.cfgs[i])
	require.NoError(c.t, err)
	c.nodes[i] = n
	return n
}

func (c *queueCluster) stop(i int) {
	if n := c.nodes[i]; n != nil {
		c.nodes[i] = nil
		require.NoError(c.t, n.Close())
	}
}

func (c *queueCluster) machine(i int) *clusterqueue.Machine {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.machines[i]
}

// leader returns the index of the node leading shard 1.
func (c *queueCluster) leader() int {
	c.t.Helper()
	found := -1
	require.Eventually(c.t, func() bool {
		for i, n := range c.nodes {
			if n == nil {
				continue
			}
			if g := n.group(1); g != nil && g.Status().Leader == n.cfg.Peer.ID {
				found = i
				return true
			}
		}
		return false
	}, 30*time.Second, 25*time.Millisecond)
	return found
}

// submit retries commands that provably did not commit.
func submitCommand(t *testing.T, n *Node, command clusterqueue.QueueCommand) clusterqueue.QueueResponse {
	t.Helper()
	data, err := clusterqueue.EncodeCommand(command)
	require.NoError(t, err)
	return submitData(t, n, command.Queue, data)
}

func submitData(t *testing.T, n *Node, queue string, data []byte) clusterqueue.QueueResponse {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var refusal error
	for {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		body, err := n.Submit(ctx, queue, data)
		cancel()
		if err != nil && errors.Is(err, ErrUnavailable) && time.Now().Before(deadline) {
			// The attempt that runs out of time reports no reason of its own.
			refusal = err
			time.Sleep(40 * time.Millisecond)
			continue
		}
		require.NoError(t, err, "node %d, the refusal before the deadline: %v", n.cfg.Peer.ID, refusal)
		reply, err := clusterqueue.DecodeResponse(body)
		require.NoError(t, err)
		require.NoError(t, reply.Err())
		return reply
	}
}

// queueSession opens a consumer session and settles one message at a time.
type queueSession struct {
	t        *testing.T
	queue    string
	inc      clusterqueue.QueueID
	sequence uint64
}

func openQueueSession(t *testing.T, n *Node, queue string) *queueSession {
	t.Helper()
	declared := submitCommand(t, n, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue})
	s := &queueSession{t: t, queue: queue, inc: declared.Queue.Incarnation}
	submitCommand(t, n, clusterqueue.QueueCommand{
		Kind: clusterqueue.OpenQueueSession, Queue: queue, Incarnation: s.inc, Session: 1, Owner: "c",
		Prefetch: 8, Consumer: true, Deadline: time.Now().Add(time.Hour).UnixNano(),
	})
	return s
}

func (s *queueSession) command(kind clusterqueue.QueueCommandKind) clusterqueue.QueueCommand {
	s.sequence++
	return clusterqueue.QueueCommand{Kind: kind, Queue: s.queue, Incarnation: s.inc, Session: 1, Owner: "c", Sequence: s.sequence}
}

// consume claims and acknowledges count messages and returns their bodies.
func (s *queueSession) consume(n *Node, count int) [][]byte {
	s.t.Helper()
	bodies := make([][]byte, 0, count)
	for range count {
		claim := s.command(clusterqueue.ClaimMessage)
		reply := submitCommand(s.t, n, claim)
		ack := s.command(clusterqueue.AckMessage)
		ack.Attempt = reply.Result.Delivery.Attempt
		submitCommand(s.t, n, ack)
		bodies = append(bodies, reply.Result.Delivery.Body)
	}
	return bodies
}

// consumeBatched claims and acknowledges count messages a batch at a time
// (ClaimBatch, then SettleBatch), up to the session's prefetch per batch, and
// returns their bodies in delivery order.
func (s *queueSession) consumeBatched(n *Node, count int) [][]byte {
	s.t.Helper()
	bodies := make([][]byte, 0, count)
	for len(bodies) < count {
		claim := s.command(clusterqueue.ClaimBatch)
		claim.ClaimLimit = uint32(min(count-len(bodies), clusterqueue.MaxClaimBatchMessages)) //nolint:gosec // at most MaxClaimBatchMessages
		claim.ClaimBytes = clusterqueue.MaxClaimBatchBytes
		reply := submitCommand(s.t, n, claim)
		require.NotEmpty(s.t, reply.Deliveries, "a claim with %d messages left took none", count-len(bodies))
		ack := s.command(clusterqueue.SettleBatch)
		ack.Settlement = clusterqueue.AckMessage
		for _, d := range reply.Deliveries {
			ack.Attempts = append(ack.Attempts, d.Attempt)
			bodies = append(bodies, d.Body)
		}
		submitCommand(s.t, n, ack)
	}
	return bodies
}

func (s *queueSession) publish(n *Node, bodies [][]byte) {
	s.t.Helper()
	batch, err := clusterqueue.EncodePublishBatch(s.queue, 0, bodies)
	require.NoError(s.t, err)
	submitData(s.t, n, s.queue, batch)
}

func (s *queueSession) publishOne(n *Node, body []byte) {
	s.t.Helper()
	command, err := clusterqueue.EncodePublishCommand(s.queue, 0, clusterqueue.PublishRecord{Body: body})
	require.NoError(s.t, err)
	submitData(s.t, n, s.queue, command)
}

type machineImage struct {
	state []byte
	crcs  []uint32
}

func captureImage(t *testing.T, m *clusterqueue.Machine) machineImage {
	t.Helper()
	state, refs, err := m.CaptureRefSnapshot()()
	require.NoError(t, err)
	var crcs []uint32
	for _, ref := range refs {
		crcs = append(crcs, ref.CRC)
	}
	return machineImage{state: state, crcs: crcs}
}

// waitCaughtUp waits until node follower has applied everything the leader has.
func (c *queueCluster) waitCaughtUp(follower, leader int) {
	c.t.Helper()
	require.Eventually(c.t, func() bool {
		fg, lg := c.nodes[follower].group(1), c.nodes[leader].group(1)
		return fg != nil && lg != nil && fg.Status().Applied != 0 && fg.Status().Applied == lg.Status().Applied
	}, 60*time.Second, 50*time.Millisecond)
}

// compactRunning checkpoints shard 1 on every running node once it has applied
// the highest commit any of them knows, and returns that index. Every entry a
// stopped node holds precedes what was committed after it stopped, so the log
// it would need is compacted wherever leadership is when it returns, and a
// snapshot is its only way back. A routine checkpoint is background work and
// may not have run, and a node that has not applied the index would
// checkpoint short of it.
func (c *queueCluster) compactRunning() uint64 {
	c.t.Helper()
	var index uint64
	for _, n := range c.nodes {
		if n != nil {
			index = max(index, n.group(1).Status().Commit)
		}
	}
	for _, n := range c.nodes {
		if n == nil {
			continue
		}
		g := n.group(1)
		require.Eventually(c.t, func() bool { return g.Status().Applied >= index }, 30*time.Second, 10*time.Millisecond)
		require.NoError(c.t, g.Snapshot(c.t.Context()))
	}
	return index
}

func queueBodies(first, count, size int) [][]byte {
	out := make([][]byte, count)
	for i := range out {
		body := bytes.Repeat([]byte{byte(first + i)}, size)
		copy(body, fmt.Sprintf("message-%d|", first+i))
		out[i] = body
	}
	return out
}

func TestTokenMsgSnapInstalledEndToEnd(t *testing.T) {
	c := newQueueCluster(t, 2, 1, 0)
	leader := c.start(0)
	require.Equal(t, 0, c.leader())
	s := openQueueSession(t, leader, "backlog")
	for i := 0; i < 5; i++ {
		s.publish(leader, queueBodies(i*20, 20, 4096))
	}
	s.consume(leader, 30)

	follower := c.start(1)
	require.Eventually(t, func() bool {
		return follower.Ready() == nil && follower.group(1) != nil && len(groupPlacement(follower.view(), 1).Voters) == 2
	}, 40*time.Second, 50*time.Millisecond)
	c.waitCaughtUp(1, 0)

	require.Positive(t, leader.snapshotsStreamed.Load(), "the joiner must have been served by a streamed token snapshot")
	want, got := captureImage(t, c.machine(0)), captureImage(t, c.machine(1))
	require.Equal(t, want.crcs, got.crcs, "the follower holds the same bodies")
	require.Len(t, got.crcs, 70)
	require.Equal(t, want.state, got.state, "the follower holds the same queue state")

	// New writes replicate normally after the install.
	s.publish(leader, queueBodies(100, 5, 1024))
	c.waitCaughtUp(1, 0)
	require.Len(t, captureImage(t, c.machine(1)).crcs, 75)
}

// A leader whose journal is under quota pressure still serves a lagging voter:
// the alarm blocks publishers, never replication, as a RabbitMQ quorum
// follower behind a disk alarm still catches up. A refusal here deadlocks a
// cluster whose replicas each hold space until another catches them up.
func TestLeaderUnderQuotaPressureStreamsSnapshotToJoiner(t *testing.T) {
	c := newQueueCluster(t, 2, 1, 256<<20)
	c.cfgs[1].JournalQuotaBytes = 0 // the receiver's own room is not under test
	leader := c.start(0)
	require.Equal(t, 0, c.leader())
	s := openQueueSession(t, leader, "full")
	fillToPressure(t, leader, s.queue)
	require.NoError(t, leader.group(1).Snapshot(t.Context()))

	follower := c.start(1)
	require.Eventually(t, func() bool {
		return follower.Ready() == nil && follower.group(1) != nil && len(groupPlacement(follower.view(), 1).Voters) == 2
	}, 20*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		fg, lg := follower.group(1), leader.group(1)
		return fg.Status().Applied != 0 && fg.Status().Applied == lg.Status().Applied
	}, 20*time.Second, 50*time.Millisecond, "the joiner never caught up from the pressured leader")
	require.Positive(t, leader.snapshotsStreamed.Load(), "the joiner must have been served by a streamed snapshot")

	command, err := clusterqueue.EncodePublishCommand(s.queue, 0, clusterqueue.PublishRecord{Body: []byte("still busy")})
	require.NoError(t, err)
	_, err = leader.Submit(t.Context(), s.queue, command)
	require.ErrorIs(t, err, clusterraft.ErrBusy, "the regime under test: publishes stay refused throughout")
}

// A restarted follower whose log the leader compacted away catches up by a
// token snapshot and a streamed body transfer, never a raw blob or a log
// replay, so its backlog has no size cap. The bodies here span several 4 MiB
// snapshot chunks.
func TestFollowerCatchesUpByTokenSnapshot(t *testing.T) {
	const (
		bodySize = 64 << 10
		batch    = 15
		batches  = 10 // 150 messages, 9.4 MiB of bodies.
		consumed = 40
	)
	c := newQueueCluster(t, 3, 3, 0)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	leader := c.nodes[leaderIndex]
	followerIndex := (leaderIndex + 1) % 3
	s := openQueueSession(t, leader, "backlog")
	s.publish(leader, queueBodies(0, batch, bodySize))
	c.waitCaughtUp(followerIndex, leaderIndex)

	c.stop(followerIndex)
	published := batch
	for b := 1; b < batches; b++ {
		s.publish(leader, queueBodies(published, batch, bodySize))
		published += batch
	}
	got := s.consume(leader, consumed)
	for i, body := range got {
		require.True(t, bytes.HasPrefix(body, []byte(fmt.Sprintf("message-%d|", i))), "consumption is in publish order")
	}
	require.Greater(t, int64(published)*bodySize, int64(2*clusterwire.MaxSnapshotChunkData))

	c.compactRunning()

	restarted := c.start(followerIndex)
	require.Eventually(t, func() bool { return restarted.Ready() == nil && restarted.group(1) != nil }, 40*time.Second, 50*time.Millisecond)
	c.waitCaughtUp(followerIndex, leaderIndex)

	// The sender counts a stream only after the follower's reply to the final
	// MsgSnap, and the follower has applied the snapshot by then, so the count
	// can trail the catch-up.
	require.Eventually(t, func() bool {
		var streamed int64
		for _, n := range c.nodes {
			streamed += n.snapshotsStreamed.Load()
		}
		return streamed > 0
	}, 10*time.Second, 20*time.Millisecond, "the follower must have been served by a streamed token snapshot")
	leaderIndex = c.leader()
	c.waitCaughtUp(followerIndex, leaderIndex)
	want, have := captureImage(t, c.machine(leaderIndex)), captureImage(t, c.machine(followerIndex))
	require.Len(t, have.crcs, published-consumed, "the follower's queue depth matches the leader's")
	require.Equal(t, want.crcs, have.crcs, "the follower's bodies match the leader's")
	require.Equal(t, want.state, have.state)
}

// A learner that joins while the leader keeps committing is still promoted,
// because it only has to trail the commit index by a few entries.
func TestPromotionUnderContinuousLoad(t *testing.T) {
	c := newQueueCluster(t, 2, 1, 0)
	leader := c.start(0)
	require.Equal(t, 0, c.leader())
	s := openQueueSession(t, leader, "load")
	s.publish(leader, queueBodies(0, 20, 2048))

	ctx, stop := context.WithCancel(context.Background())
	var load sync.WaitGroup
	var committed atomic.Int64
	load.Go(func() {
		body, err := clusterqueue.EncodePublishCommand("load", 0, clusterqueue.PublishRecord{Body: bytes.Repeat([]byte{7}, 512)})
		if err != nil {
			return
		}
		for ctx.Err() == nil {
			if _, err := leader.Submit(ctx, "load", body); err == nil {
				committed.Add(1)
			}
		}
	})
	t.Cleanup(func() { stop(); load.Wait() })

	follower := c.start(1)
	require.Eventually(t, func() bool {
		return follower.Ready() == nil && len(groupPlacement(follower.view(), 1).Voters) == 2
	}, 60*time.Second, 50*time.Millisecond, "the joiner was never promoted to voter under load")
	require.Positive(t, committed.Load(), "the load kept committing during the join")
}
