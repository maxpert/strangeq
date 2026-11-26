package cluster

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// borrowedProbe answers borrowed-body reads with a fake capture that claims a
// large reply, so the group must run its encoder off Group.mu. The encoder
// proves it by taking Group.mu through Status from another goroutine.
type borrowedProbe struct {
	queueMachine
	group    atomic.Pointer[clusterraft.Group]
	captures atomic.Int32
	queries  atomic.Int32
	offLock  atomic.Bool
}

func (m *borrowedProbe) Query(data []byte) ([]byte, error) {
	m.queries.Add(1)
	return nil, errInvalidRead
}

func (m *borrowedProbe) CaptureBorrowedBodies(data []byte) (func() ([]byte, error), int, error) {
	m.captures.Add(1)
	return func() ([]byte, error) {
		if g := m.group.Load(); g != nil {
			done := make(chan struct{})
			go func() { g.Status(); close(done) }()
			select {
			case <-done:
				m.offLock.Store(true)
			case <-time.After(2 * time.Second):
			}
		}
		return append([]byte("served:"), data...), nil
	}, 64 << 10, nil
}

// queryOnlyMachine has Query but no CaptureBorrowedBodies, like a machine
// built before the custody read existed.
type queryOnlyMachine struct {
	clusterraft.Machine
	queries *atomic.Int32
}

func (m queryOnlyMachine) Query(data []byte) ([]byte, error) {
	m.queries.Add(1)
	return []byte("query"), nil
}

// The group was created at version 4 with a body-reference snapshot, so the
// machine that reopens it must restore one.
func (m queryOnlyMachine) CaptureRefSnapshot() func() ([]byte, []clusterproposal.BodyRef, bool, error) {
	return m.Machine.(queueMachine).CaptureRefSnapshot()
}

func (m queryOnlyMachine) RestoreRefs(state []byte, refs []clusterproposal.BodyRef,
	retain func(start, end int64) (io.ReaderAt, func(), error)) error {
	return m.Machine.(queueMachine).RestoreRefs(state, refs, retain)
}

func borrowedRequest(t *testing.T) []byte {
	t.Helper()
	request, err := clusterqueue.EncodeBorrowedBodyRequest([]clusterqueue.BorrowedBodyItem{{DeadLetter: 1, Queue: "dlq"}})
	require.NoError(t, err)
	return request
}

func probeCluster(t *testing.T) (*queueCluster, []*borrowedProbe) {
	t.Helper()
	c := newQueueCluster(t, 2, 2, 128<<20)
	probes := make([]*borrowedProbe, len(c.cfgs))
	for i := range c.cfgs {
		probe := &borrowedProbe{}
		probes[i] = probe
		c.cfgs[i].NewMachine = func(uint64) clusterraft.Machine {
			probe.queueMachine = queueMachine{&clusterqueue.Machine{}}
			return probe
		}
		c.start(i)
	}
	c.leader()
	for i, n := range c.nodes {
		probes[i].group.Store(n.group(1))
	}
	return c, probes
}

func TestBorrowedReadIsFencedAndOffLock(t *testing.T) {
	c, probes := probeCluster(t)
	leaderIndex := c.leader()
	request := borrowedRequest(t)

	for name, via := range map[string]*Node{"leader": c.nodes[leaderIndex], "follower": c.nodes[1-leaderIndex]} {
		t.Run(name, func(t *testing.T) {
			probes[leaderIndex].offLock.Store(false)
			before := probes[leaderIndex].captures.Load()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			body, err := via.QueryShard(ctx, 1, request)
			require.NoError(t, err)
			require.Equal(t, append([]byte("served:"), request...), body)
			require.Equal(t, before+1, probes[leaderIndex].captures.Load(), "only the leader captures")
			require.True(t, probes[leaderIndex].offLock.Load(), "the encoder must run without Group.mu")
		})
	}
	require.Zero(t, probes[0].queries.Load()+probes[1].queries.Load(), "a borrowed read never takes the Query path")
	require.Zero(t, probes[1-leaderIndex].captures.Load())

	// Without a quorum the leader cannot fence the read, so nothing is captured.
	c.stop(1 - leaderIndex)
	before := probes[leaderIndex].captures.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	_, err := c.nodes[leaderIndex].QueryShard(ctx, 1, request)
	require.Error(t, err)
	require.Equal(t, before, probes[leaderIndex].captures.Load(), "an unfenced read must not capture")
}

// TestBorrowedReadNeverFallsBackToQuery checks that the tag is tested before
// the Query fallback, so a machine that cannot serve the read refuses it instead
// of misreading the request as a query.
func TestBorrowedReadNeverFallsBackToQuery(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 128<<20)
	var queries atomic.Int32
	for i := range c.cfgs {
		c.cfgs[i].NewMachine = func(uint64) clusterraft.Machine {
			return queryOnlyMachine{Machine: queueMachine{&clusterqueue.Machine{}}, queries: &queries}
		}
		c.start(i)
	}
	leader := c.nodes[c.leader()]
	openQueueSession(t, leader, "settle") // a read needs an applied current-term entry
	request := borrowedRequest(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.Equal(t, invalidRead, leader.executeRead(ctx, 1, request).code)
	_, err := leader.QueryShard(ctx, 1, request)
	require.ErrorIs(t, err, errInvalidRead)
	require.Zero(t, queries.Load())

	// An ordinary read on the same machine still reaches Query.
	got := leader.executeRead(ctx, 1, []byte("plain"))
	require.Equal(t, committed, got.code)
	require.Equal(t, "query", string(got.body))
	require.EqualValues(t, 1, queries.Load())
}

// A malformed borrowed request is a caller bug: refuse it, never retry it.
func TestBorrowedReadRefusesMalformedRequest(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 128<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leader := c.nodes[c.leader()]
	openQueueSession(t, leader, "settle")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got := leader.executeRead(ctx, 1, []byte{0xa9, 0xff, 0xff})
	require.Equal(t, invalidRead, got.code)
}

// The real machine, reached through the shard route: an item nobody lent
// comes back as not found, never as an error.
func TestBorrowedReadServesRealMachine(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 128<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reply, err := c.nodes[1-leaderIndex].QueryShard(ctx, 1, borrowedRequest(t))
	require.NoError(t, err)
	bodies, err := clusterqueue.DecodeBorrowedBodies(reply, 1)
	require.NoError(t, err)
	require.Len(t, bodies, 1)
	require.False(t, bodies[0].Found)
}
