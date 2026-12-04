package cluster

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

func answer(node, boot uint64, ready bool) []byte {
	raw, _ := json.Marshal(PeerVersion{NodeID: node, Boot: boot, Ready: ready})
	return raw
}

var refusedErr = fmt.Errorf("peer request: %w", &net.OpError{Op: "dial", Err: &osSyscallError{syscall.ECONNREFUSED}})

// osSyscallError stands in for os.SyscallError, the shape a dial refusal has.
type osSyscallError struct{ err error }

func (e *osSyscallError) Error() string { return e.err.Error() }
func (e *osSyscallError) Unwrap() error { return e.err }

func TestGatewayVerdicts(t *testing.T) {
	const peer = 2
	ok := func(boot uint64) probeOutcome { return classifyProbe(peer, answer(peer, boot, true), nil) }
	refused := classifyProbe(peer, nil, refusedErr)
	lost := probeOutcome{node: peer, refused: true, lost: true}
	nothing := map[string]probeOutcome{
		"timeout":      classifyProbe(peer, nil, context.DeadlineExceeded),
		"eof":          classifyProbe(peer, nil, io.ErrUnexpectedEOF),
		"reset":        classifyProbe(peer, nil, syscall.ECONNRESET),
		"http error":   classifyProbe(peer, nil, errors.New("peer operation HTTP status 503")),
		"bad hmac":     classifyProbe(peer, nil, errors.New("peer status reply authentication failed")),
		"another node": classifyProbe(peer, answer(3, 200, true), nil),
		"garbage":      classifyProbe(peer, []byte("{"), nil),
		"boot 0":       classifyProbe(peer, answer(peer, 0, true), nil),
	}
	gw := func(boot uint64) clusterqueue.Gateway { return clusterqueue.Gateway{Node: peer, Boot: boot} }
	run := func(outcomes ...probeOutcome) *gatewayHealth {
		h := &gatewayHealth{self: clusterqueue.Gateway{Node: 1, Boot: 50}}
		for _, o := range outcomes {
			h.record(o)
		}
		return h
	}
	cases := []struct {
		name     string
		outcomes []probeOutcome
		dead     []uint64
		alive    []uint64
	}{
		{"answering is up", []probeOutcome{ok(100)}, nil, []uint64{100}},
		{"one refusal is not proof", []probeOutcome{ok(100), refused}, nil, []uint64{100}},
		{"two refusals are", []probeOutcome{ok(100), refused, refused}, []uint64{100, 99}, nil},
		{"refusal, answer, refusal is not", []probeOutcome{ok(100), refused, ok(100), refused}, nil, []uint64{100}},
		{"a newer boot replaces", []probeOutcome{ok(100), ok(200)}, []uint64{100}, []uint64{200}},
		{"restart behind silence: proof without a refusal", []probeOutcome{ok(100), nothing["timeout"],
			nothing["timeout"], nothing["timeout"], ok(200)}, []uint64{100}, []uint64{200}},
		{"a boot newer than any answer is never judged", []probeOutcome{ok(100), refused, refused}, []uint64{100},
			[]uint64{300}},
		{"refusals before any answer prove nothing", []probeOutcome{refused, refused, refused}, nil, []uint64{100}},
		{"a lost stream's refused endpoint is proof", []probeOutcome{ok(100), lost}, []uint64{100, 99}, []uint64{300}},
		{"the same boot answering again withdraws it", []probeOutcome{ok(100), lost, ok(100)}, nil, []uint64{100}},
		{"not ready, same boot", []probeOutcome{ok(100), classifyProbe(peer, answer(peer, 100, false), nil)}, nil,
			[]uint64{100}},
	}
	for name, o := range nothing {
		cases = append(cases, struct {
			name     string
			outcomes []probeOutcome
			dead     []uint64
			alive    []uint64
		}{"silence: " + name, []probeOutcome{ok(100), o, o, o, o, o}, nil, []uint64{100}})
		cases = append(cases, struct {
			name     string
			outcomes []probeOutcome
			dead     []uint64
			alive    []uint64
		}{"breaks the refusal run: " + name, []probeOutcome{ok(100), refused, o, refused}, nil, []uint64{100}})
	}
	for _, c := range cases {
		h := run(c.outcomes...)
		for _, b := range c.dead {
			require.True(t, h.dead(gw(b)), "%s: boot %d", c.name, b)
		}
		for _, b := range c.alive {
			require.False(t, h.dead(gw(b)), "%s: boot %d", c.name, b)
		}
	}
	h := run()
	require.True(t, h.dead(clusterqueue.Gateway{Node: 1, Boot: 49}), "own node, another boot")
	require.False(t, h.dead(clusterqueue.Gateway{Node: 1, Boot: 50}), "own process")
	require.False(t, h.dead(clusterqueue.Gateway{Node: 3, Boot: 1}), "a node never probed")
}

func TestGatewaySweepIsDue(t *testing.T) {
	now := time.Unix(100, 0)
	led := map[uint64]bool{4: true}
	require.True(t, sweepDue(true, led, led, now, now, gatewaySweepInterval), "a verdict changed")
	require.True(t, sweepDue(false, led, map[uint64]bool{}, now, now, gatewaySweepInterval), "a group was gained")
	require.True(t, sweepDue(false, led, led, now.Add(-gatewaySweepInterval), now, gatewaySweepInterval), "the interval passed")
	require.False(t, sweepDue(false, led, led, now.Add(-time.Second), now, gatewaySweepInterval))
	require.False(t, sweepDue(false, map[uint64]bool{}, led, now, now, gatewaySweepInterval), "losing a group is no reason")
}

// gatewayTestMachine applies "open:<node>:<boot>" and the test hook's
// "down:<node>:<boot>", and counts the downs it applied.
type gatewayTestMachine struct {
	mu    sync.Mutex
	open  []string
	downs map[string]int
	// sticky keeps the opens a down releases: a gateway that reopens them.
	sticky bool
}

func (m *gatewayTestMachine) Apply(data []byte) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := string(data)
	if g, ok := strings.CutPrefix(s, "down:"); ok {
		if m.downs == nil {
			m.downs = map[string]int{}
		}
		m.downs[g]++
		if m.sticky {
			return []byte("{}")
		}
		m.open = slices.DeleteFunc(m.open, func(o string) bool { return o == "open:"+g })
	} else if !slices.Contains(m.open, s) {
		m.open = append(m.open, s)
	}
	return []byte("{}")
}
func (m *gatewayTestMachine) Snapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return json.Marshal(m.open)
}
func (m *gatewayTestMachine) Restore(data []byte) error { return json.Unmarshal(data, &m.open) }

func (m *gatewayTestMachine) Gateways(dst []clusterqueue.Gateway) []clusterqueue.Gateway {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, o := range m.open {
		parts := strings.Split(o, ":")
		node, _ := strconv.ParseUint(parts[1], 10, 64)
		boot, _ := strconv.ParseUint(parts[2], 10, 64)
		dst = append(dst, clusterqueue.Gateway{Node: node, Boot: boot})
	}
	return dst
}

type gatewayCluster struct {
	nodes      []*Node
	machinesMu sync.Mutex
	machines   map[[2]uint64]*gatewayTestMachine // node, group
	// rounds counts each node's gateway rounds.
	rounds [3]atomic.Int64
	// swept counts node 1's rounds whose tick swept.
	swept atomic.Int64
}

func (c *gatewayCluster) machine(node, group uint64) *gatewayTestMachine {
	c.machinesMu.Lock()
	defer c.machinesMu.Unlock()
	return c.machines[[2]uint64{node, group}]
}

// downs is the GatewayDowns for gateway that node 1's machine of group applied.
func (c *gatewayCluster) downs(group uint64, gateway string) int {
	m := c.machine(1, group)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.downs[gateway]
}

// startGatewayCluster opens three nodes whose queue machines are
// gatewayTestMachines.
func startGatewayCluster(t *testing.T, shards uint64) *gatewayCluster {
	t.Helper()
	token := make([]byte, 32)
	_, err := rand.Read(token)
	require.NoError(t, err)
	peers := make([]Peer, 3)
	for i := range peers {
		socket, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		peers[i] = Peer{uint64(i + 1), socket.Addr().String()}
		require.NoError(t, socket.Close())
	}
	dir := t.TempDir()
	c := &gatewayCluster{machines: map[[2]uint64]*gatewayTestMachine{}, nodes: make([]*Node, 3)}
	configs := make([]Config, 3)
	for i, peer := range peers {
		configs[i] = Config{
			ClusterID: "gateway-test", Peer: peer, Listen: peer.Address,
			Directory: filepath.Join(dir, fmt.Sprint(peer.ID)), Seeds: peers, Shards: shards,
			Token: base64.RawURLEncoding.EncodeToString(token), AllowInsecure: true,
			NewMachine: func(group uint64) clusterraft.Machine {
				m := &gatewayTestMachine{}
				c.machinesMu.Lock()
				c.machines[[2]uint64{peer.ID, group}] = m
				c.machinesMu.Unlock()
				return m
			},
			GatewayDownCommand: func(node, boot uint64, _ time.Time) []byte {
				return fmt.Appendf(nil, "down:%d:%d", node, boot)
			},
		}
		require.NoError(t, Initialize(configs[i]))
	}
	for i := range configs {
		n, err := Open(configs[i])
		require.NoError(t, err)
		n.observeGatewayRound = func(swept bool) {
			c.rounds[i].Add(1)
			if swept && i == 0 {
				c.swept.Add(1)
				// sweepOnce: the rescan it asked for has run; none follows.
				n.gatewaySweepEvery.CompareAndSwap(sweepNow, int64(time.Hour))
			}
		}
		c.nodes[i] = n
		t.Cleanup(func() { _ = n.Close() })
	}
	for _, n := range c.nodes {
		require.Eventually(t, func() bool { return n.Ready() == nil }, 10*time.Second, 20*time.Millisecond)
	}
	return c
}

// awaitRounds waits until each of nodes (indexes) has run n more gateway
// rounds than it had when called.
func (c *gatewayCluster) awaitRounds(t *testing.T, n int64, nodes ...int) {
	t.Helper()
	start := make([]int64, len(nodes))
	for j, i := range nodes {
		start[j] = c.rounds[i].Load()
	}
	require.Eventually(t, func() bool {
		for j, i := range nodes {
			if c.rounds[i].Load()-start[j] < n {
				return false
			}
		}
		return true
	}, 10*time.Second, time.Millisecond, "the gateway loops stopped running rounds")
}

// sweepNow is the sweep interval that makes node 1's next tick rescan.
const sweepNow = 1

// sweepOnce has node 1's next tick rescan its groups, once, and returns the
// count of tick sweeps after it. Until the next sweepOnce no rescan follows,
// so whatever is released after it was released by a verdict or completion.
func (c *gatewayCluster) sweepOnce(t *testing.T) int64 {
	t.Helper()
	before := c.swept.Load()
	c.nodes[0].gatewaySweepEvery.Store(sweepNow)
	require.Eventually(t, func() bool { return c.swept.Load() > before }, 10*time.Second, time.Millisecond)
	return c.swept.Load()
}

// queuesByGroup names one queue per group.
func queuesByGroup(shards uint64) map[uint64]string {
	queues := map[uint64]string{}
	for i := 0; uint64(len(queues)) < shards; i++ {
		q := fmt.Sprintf("q%d", i)
		if _, ok := queues[groupFor(q, shards)]; !ok {
			queues[groupFor(q, shards)] = q
		}
	}
	return queues
}

// When node 3's process dies, the leader of each group holding a session of
// it proposes one GatewayDown; groups without one get none, and node 2's
// sessions stay.
func TestLeaderProposesGatewayDown(t *testing.T) {
	const shards = 4
	c := startGatewayCluster(t, shards)
	nodes := c.nodes
	_, boot3 := nodes[2].Gateway()
	_, boot2 := nodes[1].Gateway()
	// One queue per group: groups 1 and 2 hold a session of node 3, every
	// group one of node 2.
	for group, q := range queuesByGroup(shards) {
		if group <= 2 {
			submitGatewayOpen(t, nodes[0], q, fmt.Sprintf("open:3:%d", boot3))
		}
		submitGatewayOpen(t, nodes[0], q, fmt.Sprintf("open:2:%d", boot2))
	}
	// Every node has verified node 3's boot by now: a few rounds.
	c.awaitRounds(t, 3, 0, 1, 2)

	require.NoError(t, nodes[2].Close())
	down := fmt.Sprintf("3:%d", boot3)
	require.Eventually(t, func() bool {
		return c.downs(1, down) > 0 && c.downs(2, down) > 0
	}, 10*time.Second, 10*time.Millisecond)
	// Four more rounds on each live node, each a chance to propose again.
	c.awaitRounds(t, 4, 0, 1)
	for group := uint64(1); group <= shards; group++ {
		for _, node := range []uint64{1, 2} {
			m := c.machine(node, group)
			m.mu.Lock()
			want := map[bool]int{true: 1, false: 0}[group <= 2]
			require.Equal(t, want, m.downs[down], "node %d group %d: one proposal, by the leader only", node, group)
			require.Contains(t, m.open, fmt.Sprintf("open:2:%d", boot2), "node 2 is alive")
			require.Len(t, m.downs, map[bool]int{true: 1, false: 0}[group <= 2], "nothing else is down")
			m.mu.Unlock()
		}
	}
}

// ledByNode1 is the data groups whose preferred leader is node 1, once every
// group is led by its preferred leader (reconcile moves it there): with no
// election or transfer left to fall in a test's window, every sweeping tick
// node 1 makes after this is one a test can count. The ranks are fixed by
// the cluster ID, so the set is too: with 8 shards it is not empty.
func ledByNode1(t *testing.T, c *gatewayCluster, shards uint64) []uint64 {
	t.Helper()
	var led []uint64
	require.Eventually(t, func() bool {
		led = led[:0]
		v := c.nodes[0].view()
		for group := uint64(1); group <= shards; group++ {
			preferred := desiredMembers(v, group)[0]
			for _, n := range c.nodes {
				if n.group(group).Status().Leader != preferred {
					return false
				}
			}
			if preferred == 1 {
				led = append(led, group)
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond, "every group led by its preferred leader")
	require.NotEmpty(t, led, "node 1 is the preferred leader of a group")
	return led
}

// A verdict sweeps at once: node 3's close reaches GatewayDown on the groups
// node 1 leads before any of node 1's ticks sweeps. Node 3 is drained first,
// so it leads no group when it closes: a group whose leader closed would move
// to node 1 at an election, and a gained group is a tick's own reason to
// sweep.
func TestGatewaySweepIsEventDriven(t *testing.T) {
	const shards = 8
	c := startGatewayCluster(t, shards)
	_, boot3 := c.nodes[2].Gateway()
	queues := queuesByGroup(shards)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	_, err := c.nodes[0].catalogWriteChecked(ctx, catalogCommand{DrainNode: 3})
	cancel()
	require.NoError(t, err)
	// Every data group is led by its preferred leader, which a drained
	// node never is.
	led := ledByNode1(t, c, shards)
	for _, group := range led {
		submitGatewayOpen(t, c.nodes[0], queues[group], fmt.Sprintf("open:3:%d", boot3))
	}
	// Node 1 has verified node 3's boot, and swept the opens; no rescan
	// follows.
	swept := c.sweepOnce(t)
	require.NoError(t, c.nodes[2].Close())
	down := fmt.Sprintf("3:%d", boot3)
	require.Eventually(t, func() bool {
		for _, group := range led {
			if c.downs(group, down) == 0 {
				return false
			}
		}
		return true
	}, 10*time.Second, time.Millisecond)
	require.Equal(t, swept, c.swept.Load(), "released with no sweeping tick")
}

// More dead gateways than proposals in flight are all released without the
// periodic rescan: a completion with work skipped sweeps at once. One rescan
// finds them all; no other follows.
func TestGatewayDownFanOutIsNotTickBound(t *testing.T) {
	const shards = 8
	c := startGatewayCluster(t, shards)
	c.nodes[0].gatewaySweepEvery.Store(int64(time.Hour))
	_, boot3 := c.nodes[2].Gateway()
	queues := queuesByGroup(shards)
	led := ledByNode1(t, c, shards)
	// A canary proves node 1 has verified node 3's boot, so no verdict sweeps
	// the opens below before the rescan does.
	canary := fmt.Sprintf("3:%d", boot3-1000)
	submitGatewayOpen(t, c.nodes[0], queues[led[0]], "open:"+canary)
	c.sweepOnce(t)
	require.Eventually(t, func() bool { return c.downs(led[0], canary) > 0 }, 10*time.Second, time.Millisecond)
	// Twice the cap of node 3's earlier lives (E1: older than its verified
	// boot) on groups node 1 leads.
	var dead []string
	for i := range 2 * gatewayProposals {
		group := led[i%len(led)]
		gateway := fmt.Sprintf("3:%d", boot3-uint64(i+1))
		dead = append(dead, fmt.Sprintf("%d/%s", group, gateway))
		submitGatewayOpen(t, c.nodes[0], queues[group], "open:"+gateway)
	}
	released := func() int {
		count := 0
		for _, d := range dead {
			var group uint64
			var gateway string
			_, _ = fmt.Sscanf(d, "%d/%s", &group, &gateway)
			if c.downs(group, gateway) > 0 {
				count++
			}
		}
		return count
	}
	require.Zero(t, released(), "nothing is released before a rescan finds the opens")
	swept := c.sweepOnce(t)
	require.Eventually(t, func() bool { return released() == len(dead) }, 10*time.Second, time.Millisecond,
		"every dead gateway is released without another rescan")
	require.Equal(t, swept, c.swept.Load(), "no wait for the rescan")
}

// A proposal is one GatewayDown: it reports a gateway still listed and leaves
// the next one to the loop's current verdict, so a gateway whose verdict was
// withdrawn while it reopened sessions is released no more.
func TestProposerStopsWhenVerdictIsWithdrawn(t *testing.T) {
	const shards = 8
	c := startGatewayCluster(t, shards)
	led := ledByNode1(t, c, shards)
	group := led[0]
	m := c.machine(1, group)
	m.mu.Lock()
	m.sticky = true // the gateway reopens what each GatewayDown releases
	m.mu.Unlock()
	// Node 2 lives: the loop never judges it, so this proposal is the only one.
	_, boot2 := c.nodes[1].Gateway()
	submitGatewayOpen(t, c.nodes[0], queuesByGroup(shards)[group], fmt.Sprintf("open:2:%d", boot2))
	p := gatewayProposal{group: group, gateway: clusterqueue.Gateway{Node: 2, Boot: boot2}}
	done := make(chan proposalDone, 1)
	c.nodes[0].wg.Add(1)
	go c.nodes[0].proposeGatewayDown(c.nodes[0].group(group), p, time.Now(), done)
	select {
	case result := <-done:
		require.Equal(t, proposalDone{gatewayProposal: p, more: true}, result)
	case <-time.After(10 * time.Second):
		t.Fatal("the proposal did not complete")
	}
	require.Equal(t, 1, c.downs(group, fmt.Sprintf("2:%d", boot2)), "one GatewayDown per proposal")
}

func submitGatewayOpen(t *testing.T, n *Node, q, open string) {
	t.Helper()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := n.Submit(ctx, q, []byte(open))
		return err == nil
	}, 8*time.Second, 20*time.Millisecond)
}
