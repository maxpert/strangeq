package cluster

import (
	"crypto/sha256"
	"io"
	"net"
	"sync"
	"sync/atomic"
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

func (m loggedQueueMachine) ApplyJournaledReply(data []byte, wantReply bool, source io.ReaderAt) ([]byte, func() ([]byte, error), error) {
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
// first group stays full for a while (the product's refusal: ErrBusy), then
// a follower's connections are cut mid-stream under load. Nothing spins,
// the lane's other group keeps committing, every publish is acknowledged,
// and all three nodes end with the same applied index, the same bytes at
// every applied log position and the same machine image for both groups.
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
		if !t.Failed() {
			return
		}
		// What a failure needs explained: who led, and whether the lane's
		// streams flapped (opens), refused (nacks) or stood still (frames).
		for _, n := range c.nodes {
			if n == nil {
				continue
			}
			for _, group := range []uint64{stalledGroup, otherGroup} {
				if g := n.group(group); g != nil {
					t.Logf("node %d group %d: %+v", n.cfg.Peer.ID, group, g.Status())
				}
			}
			t.Logf("node %d lane 1 out: %+v, send charge %d", n.cfg.Peer.ID, n.streamsOut[1].Snapshot(), n.sendBytes.Load())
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
	at := func(group uint64, last *Node) *Node {
		for _, n := range c.nodes {
			if n.group(group).Status().Leader == n.cfg.Peer.ID {
				return n
			}
		}
		return last
	}
	otherLeader := at(otherGroup, leader)

	// Phase 1: a follower of the stalled group refuses its frames for 1.5 s.
	// The group's publishes go to its leader of this moment: the follower
	// hears nothing of the group meanwhile and could not route them.
	// Reconcile still hands leaderships around after start: wait until it
	// asked for none for a while, or the leaders picked here are stale and
	// a publish is forwarded to a node this test made deaf.
	var transferred atomic.Int64
	observe := func(uint64, uint64) { transferred.Store(time.Now().UnixNano()) }
	for _, n := range c.nodes {
		n.observeTransfer.Store(&observe)
	}
	transferred.Store(time.Now().UnixNano())
	require.Eventually(t, func() bool {
		return time.Since(time.Unix(0, transferred.Load())) > 500*time.Millisecond
	}, 30*time.Second, 20*time.Millisecond, "leadership never settled")
	leader = c.nodes[c.leader()]
	otherLeader = at(otherGroup, otherLeader)
	var follower *Node
	for _, n := range c.nodes {
		if n != leader {
			follower = n
			break
		}
	}
	follower.receipts.mu.Lock()
	inbox := follower.receipts.groups[follower.group(stalledGroup)]
	follower.receipts.mu.Unlock()
	require.NotNil(t, inbox, "the follower never received a frame for the group")
	stall := func(full bool) {
		follower.receipts.mu.Lock()
		defer follower.receipts.mu.Unlock()
		if full {
			inbox.bytes += raftGroupInboxBytes
		} else {
			inbox.bytes -= raftGroupInboxBytes
		}
	}
	// The stall ends by its own clock, whatever the publishes do, and the
	// publishes are bounded by count: nothing here consumes, so every body
	// stays in the journal, and a loop bounded only by time fills the quota
	// to its pressure line on a fast machine. The leader then refuses every
	// publish (ErrQuotaPressure), as it must, and the test would be reading
	// the quota instead of the streams.
	const stalledFor, stalledRounds = 1500 * time.Millisecond, 160
	nacksBefore, _ := c.streamNacks()
	var nacks, opens uint64
	lifted := make(chan struct{})
	stall(true)
	lift := time.AfterFunc(stalledFor, func() {
		nacks, opens = c.streamNacks()
		stall(false)
		close(lifted)
	})
	defer lift.Stop()
	published, during := 4, 0
	for range stalledRounds {
		leader, otherLeader = at(stalledGroup, leader), at(otherGroup, otherLeader)
		stalledQueue.publish(leader, queueBodies(published, 2, 64<<10))
		otherQueue.publish(otherLeader, queueBodies(published, 2, 64<<10))
		published += 2
		select {
		case <-lifted:
		default:
			during++
			continue
		}
		break
	}
	<-lifted
	require.Positive(t, nacks-nacksBefore, "the full inbox must refuse frames")
	require.Less(t, nacks-nacksBefore, uint64(2000), "refusals must not spin: Raft probes once per heartbeat")
	require.LessOrEqual(t, opens, uint64(2), "a refusal must not cost the stream: a lane redialed")
	require.GreaterOrEqual(t, during, 3, "both of the lane's groups must keep committing while one follower refuses one of them")

	// Phase 2: cut node 3's connections three times under larger publishes.
	cuts := make(chan struct{})
	go func() {
		defer close(cuts)
		for range 3 {
			time.Sleep(80 * time.Millisecond)
			relay.cut()
		}
	}()
	for range 12 {
		leader, otherLeader = at(stalledGroup, leader), at(otherGroup, otherLeader)
		stalledQueue.publish(leader, queueBodies(published, 2, 256<<10))
		otherQueue.publish(otherLeader, queueBodies(published, 2, 256<<10))
		published += 2
	}
	<-cuts

	for _, group := range []uint64{stalledGroup, otherGroup} {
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
	for _, n := range c.nodes {
		require.Eventually(t, func() bool { return n.sendBytes.Load() == 0 }, 10*time.Second, 5*time.Millisecond,
			"node %d kept a send charge", n.cfg.Peer.ID)
	}
}
