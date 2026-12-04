package cluster

import (
	"crypto/sha256"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// cut closes every live connection where it stands: under load a stream
// dies in the middle of a frame.
func (r *raftLaneRelay) cut() {
	r.mu.Lock()
	conns := r.conns
	r.conns = nil
	r.mu.Unlock()
	for _, conn := range conns {
		conn.Close()
	}
}

type streamClusterMachines struct {
	mu sync.Mutex
	at map[[2]uint64]*clusterqueue.Machine // node, group
	// log holds, per node and group, the digest of every command the group
	// applied since its machine was last restored, in log order. A snapshot
	// stands for a prefix of the log, so each node's list is a suffix of
	// the list of a node that was never restored: their last entries are
	// the same log indexes.
	log map[[2]uint64][][sha256.Size]byte
}

// loggedQueueMachine records the bytes of every command its group applies.
type loggedQueueMachine struct {
	queueMachine
	all *streamClusterMachines
	key [2]uint64
}

func (m loggedQueueMachine) applied(data []byte) {
	m.all.mu.Lock()
	m.all.log[m.key] = append(m.all.log[m.key], sha256.Sum256(data))
	m.all.mu.Unlock()
}

func (m loggedQueueMachine) Apply(data []byte) []byte {
	m.applied(data)
	return m.queueMachine.Apply(data)
}

func (m loggedQueueMachine) ApplyCommitted(data []byte, wantReply bool) ([]byte, error) {
	m.applied(data)
	return m.queueMachine.ApplyCommitted(data, wantReply)
}

func (m loggedQueueMachine) ApplyJournaled(data []byte, wantReply bool, source io.ReaderAt) ([]byte, error) {
	m.applied(data)
	return m.queueMachine.ApplyJournaled(data, wantReply, source)
}

func (m loggedQueueMachine) ApplyJournaledReply(data []byte, wantReply bool, source io.ReaderAt) (reply []byte, encode func() ([]byte, error), err error) {
	m.applied(data)
	return m.queueMachine.ApplyJournaledReply(data, wantReply, source)
}

func (m loggedQueueMachine) restored() {
	m.all.mu.Lock()
	m.all.log[m.key] = nil
	m.all.mu.Unlock()
}

func (m loggedQueueMachine) Restore(state []byte) error {
	m.restored()
	return m.queueMachine.Restore(state)
}

func (m loggedQueueMachine) RestoreRefs(state []byte, refs []clusterproposal.BodyRef, holds clusterproposal.SpanHolds) error {
	m.restored()
	return m.queueMachine.RestoreRefs(state, refs, holds)
}

// streamNacks sums the NACKs the nodes read and returns the most streams any
// node opened on one lane: with two peers, more than two means a redial.
func (c *queueCluster) streamNacks() (nacks, opens uint64) {
	for _, n := range c.nodes {
		for lane := range n.streamsOut {
			nacks += n.streamsOut[lane].Nacks.Load()
			opens = max(opens, n.streamsOut[lane].Opens.Load())
		}
	}
	return nacks, opens
}

// Three real nodes, two groups on one lane. One follower's inbox for the
// first group stays full while both groups commit a fixed number of rounds
// (the product's refusal: ErrBusy), then a follower's connections are cut
// mid-stream under load. The refusal never costs the lane its stream, every
// publish is acknowledged, and all three nodes end with the same applied
// index, the same bytes at every applied log position and the same machine
// image for both groups. That a refusal costs Raft one probe and never a
// spin is TestRaftRefusalProbesOncePerHeartbeat's exact count.
func TestRaftStreamsConvergeThroughRefusalsAndCuts(t *testing.T) {
	const shards = raftDataLanes + 1
	const stalledGroup, otherGroup = 1, 1 + raftDataLanes // both on lane 1
	c := newQueueClusterShards(t, 3, 3, 256<<20, shards)
	machines := &streamClusterMachines{at: make(map[[2]uint64]*clusterqueue.Machine),
		log: make(map[[2]uint64][][sha256.Size]byte)}
	relay := &raftLaneRelay{}
	for i := range c.cfgs {
		node := c.cfgs[i].Peer.ID
		c.cfgs[i].NewMachine = func(group uint64) clusterraft.Machine {
			m := &clusterqueue.Machine{}
			machines.mu.Lock()
			machines.at[[2]uint64{node, group}] = m
			machines.mu.Unlock()
			return loggedQueueMachine{queueMachine{m}, machines, [2]uint64{node, group}}
		}
	}
	// Node 3 is reached through a relay that the test can cut.
	var err error
	relay.listener, err = net.Listen("tcp", c.cfgs[2].Peer.Address)
	require.NoError(t, err)
	c.cfgs[2].Listen = journalTestPeerAddress(t)
	relay.target = c.cfgs[2].Listen
	go relay.serve()
	t.Cleanup(relay.close)
	for i := range c.nodes {
		c.start(i)
	}
	t.Cleanup(func() {
		if t.Failed() {
			logLaneState(t, c, stalledGroup, otherGroup)
		}
	})
	queues := queuesByGroup(shards)
	leader := c.nodes[c.leader()]
	stalledQueue := openQueueSession(t, leader, queues[stalledGroup])
	otherQueue := openQueueSession(t, leader, queues[otherGroup])
	stalledQueue.publish(leader, queueBodies(0, 4, 1024))
	otherQueue.publish(leader, queueBodies(0, 4, 1024))
	// A publish goes to the node that leads its group at that moment: a
	// leadership can still move under load, and a command forwarded through
	// a cut connection has an uncertain outcome, which is not what this test
	// is about.
	at := func(group uint64, last *Node) *Node { return groupLeader(c, group, last) }
	otherLeader := at(otherGroup, leader)
	published := 4
	round := func(size int) {
		t.Helper()
		leader, otherLeader = at(stalledGroup, leader), at(otherGroup, otherLeader)
		stalledQueue.publish(leader, queueBodies(published, 2, size))
		otherQueue.publish(otherLeader, queueBodies(published, 2, size))
		published += 2
	}

	// Phase 1: a follower of the stalled group refuses every frame of it.
	// The deaf node is neither the group's leader nor the voter reconcile
	// hands its leadership to (desiredMembers[0]), so no transfer can make
	// it lead, and with PreVote and CheckQuorum it wins no election it
	// cannot hear: the group commits through the other two all along.
	leader = at(stalledGroup, leader)
	preferred := desiredMembers(leader.view(), stalledGroup)[0]
	var follower *Node
	for _, n := range c.nodes {
		if n != leader && n.cfg.Peer.ID != preferred {
			follower = n
			break
		}
	}
	var inbox *raftInbox
	require.Eventually(t, func() bool {
		follower.receipts.mu.Lock()
		defer follower.receipts.mu.Unlock()
		inbox = follower.receipts.groups[follower.group(stalledGroup)]
		return inbox != nil
	}, 10*time.Second, 5*time.Millisecond, "the follower never received a frame for the group")
	stall := func(full bool) {
		follower.receipts.mu.Lock()
		defer follower.receipts.mu.Unlock()
		if full {
			inbox.bytes += raftGroupInboxBytes
		} else {
			inbox.bytes -= raftGroupInboxBytes
		}
	}
	// The stall ends after a fixed number of rounds, not by a clock: nothing
	// here consumes, so every body stays in the journal, and the rounds stay
	// well under the quota's pressure line, past which the leader refuses
	// every publish (ErrQuotaPressure) and the test would be reading the
	// quota instead of the streams.
	const stalledRounds = 40
	nacksBefore, _ := c.streamNacks()
	stall(true)
	round(64 << 10)
	require.Eventually(t, func() bool { nacks, _ := c.streamNacks(); return nacks > nacksBefore }, 10*time.Second,
		5*time.Millisecond, "the full inbox must refuse frames")
	// With the refusal in force, both of the lane's groups keep committing:
	// each round is acknowledged before the stall is lifted.
	for range stalledRounds {
		round(64 << 10)
	}
	stall(false)
	// The follower catches up through the stream that refused it: the
	// leader's next frames to it travel on that stream, so a refusal that
	// had cost the stream shows as a redial here.
	round(64 << 10)
	requireGroupConverged(t, c, machines, stalledGroup)
	_, opens := c.streamNacks()
	require.LessOrEqual(t, opens, uint64(2), "a refusal must not cost the stream: a lane redialed")

	// Phase 2: cut node 3's connections three times, each cut racing a round
	// of larger publishes in flight.
	cut, cutsDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(cutsDone)
		for range cut {
			relay.cut()
		}
	}()
	for i := range 12 {
		if i%4 == 1 {
			cut <- struct{}{}
		}
		round(256 << 10)
	}
	close(cut)
	<-cutsDone

	for _, group := range []uint64{stalledGroup, otherGroup} {
		requireGroupConverged(t, c, machines, group)
	}
	for _, n := range c.nodes {
		require.Eventually(t, func() bool { return n.sendBytes.Load() == 0 }, 10*time.Second, 5*time.Millisecond,
			"node %d kept a send charge", n.cfg.Peer.ID)
	}
}

// requireGroupConverged waits until all three nodes applied the same index of
// group, then requires the same bytes at every applied log position and the
// same machine image on each.
func requireGroupConverged(t *testing.T, c *queueCluster, machines *streamClusterMachines, group uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		applied := c.nodes[0].group(group).Status().Applied
		for _, n := range c.nodes[1:] {
			if g := n.group(group); g == nil || g.Status().Applied != applied {
				return false
			}
		}
		return applied != 0
	}, 60*time.Second, 20*time.Millisecond, "group %d did not converge", group)
	machines.mu.Lock()
	// A lost or refused frame must never become a different log: every
	// node applied the same bytes at every position, not merely the
	// same number of entries with the same outcome.
	wantLog := machines.log[[2]uint64{1, group}]
	for node := uint64(2); node <= 3; node++ {
		if other := machines.log[[2]uint64{node, group}]; len(other) > len(wantLog) {
			wantLog = other
		}
	}
	require.NotEmpty(t, wantLog, "group %d applied nothing", group)
	for node := uint64(1); node <= 3; node++ {
		got := machines.log[[2]uint64{node, group}]
		require.NotEmpty(t, got, "group %d: node %d applied nothing after its snapshot", group, node)
		skipped := len(wantLog) - len(got)
		for at := range got {
			require.Equal(t, wantLog[skipped+at], got[at],
				"group %d: node %d's applied entry differs %d entries before the end of the log", group, node, len(got)-at)
		}
	}
	want := captureImage(t, machines.at[[2]uint64{1, group}])
	for node := uint64(2); node <= 3; node++ {
		require.Equal(t, want, captureImage(t, machines.at[[2]uint64{node, group}]),
			"group %d: node %d's machine differs from node 1's", group, node)
	}
	machines.mu.Unlock()
}

// logLaneState logs what a failure needs explained: who led groups, and
// whether lane 1's streams flapped (opens), refused (nacks) or stood still
// (frames).
func logLaneState(t *testing.T, c *queueCluster, groups ...uint64) {
	for _, n := range c.nodes {
		if n == nil {
			continue
		}
		for _, group := range groups {
			if g := n.group(group); g != nil {
				t.Logf("node %d group %d: %+v", n.cfg.Peer.ID, group, g.Status())
			}
		}
		t.Logf("node %d lane 1 out: %+v, send charge %d", n.cfg.Peer.ID, n.streamsOut[1].Snapshot(), n.sendBytes.Load())
	}
}

// groupLeader is the node that leads group now, else last.
func groupLeader(c *queueCluster, group uint64, last *Node) *Node {
	for _, n := range c.nodes {
		if n.group(group).Status().Leader == n.cfg.Peer.ID {
			return n
		}
	}
	return last
}
