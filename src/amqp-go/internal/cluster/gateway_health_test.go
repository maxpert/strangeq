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
	require.True(t, sweepDue(true, led, led, now, now), "a verdict changed")
	require.True(t, sweepDue(false, led, map[uint64]bool{}, now, now), "a group was gained")
	require.True(t, sweepDue(false, led, led, now.Add(-gatewaySweepInterval), now), "the interval passed")
	require.False(t, sweepDue(false, led, led, now.Add(-time.Second), now))
	require.False(t, sweepDue(false, map[uint64]bool{}, led, now, now), "losing a group is no reason")
}

// gatewayTestMachine applies "open:<node>:<boot>" and the test hook's
// "down:<node>:<boot>", and counts the downs it applied.
type gatewayTestMachine struct {
	mu    sync.Mutex
	open  []string
	downs map[string]int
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

// When node 3's process dies, the leader of each group holding a session of
// it proposes one GatewayDown within a few probe rounds; groups without one
// get none, and node 2's sessions stay.
func TestLeaderProposesGatewayDown(t *testing.T) {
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
	const shards = 4
	dir := t.TempDir()
	var machinesMu sync.Mutex
	machines := map[[2]uint64]*gatewayTestMachine{} // node, group
	var rounds atomic.Int64
	nodes := make([]*Node, 3)
	configs := make([]Config, 3)
	for i, peer := range peers {
		configs[i] = Config{
			ClusterID: "gateway-test", Peer: peer, Listen: peer.Address,
			Directory: filepath.Join(dir, fmt.Sprint(peer.ID)), Seeds: peers, Shards: shards,
			Token: base64.RawURLEncoding.EncodeToString(token), AllowInsecure: true,
			NewMachine: func(group uint64) clusterraft.Machine {
				m := &gatewayTestMachine{}
				machinesMu.Lock()
				machines[[2]uint64{peer.ID, group}] = m
				machinesMu.Unlock()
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
		n.observeGatewayRound = func(bool) { rounds.Add(1) }
		nodes[i] = n
		t.Cleanup(func() { _ = n.Close() })
	}
	for _, n := range nodes {
		require.Eventually(t, func() bool { return n.Ready() == nil }, 8*time.Second, 20*time.Millisecond)
	}
	_, boot3 := nodes[2].Gateway()
	_, boot2 := nodes[1].Gateway()
	// One queue per group: groups 1 and 2 hold a session of node 3, every
	// group one of node 2.
	queues := map[uint64]string{}
	for i := 0; len(queues) < shards; i++ {
		q := fmt.Sprintf("q%d", i)
		if _, ok := queues[groupFor(q, shards)]; !ok {
			queues[groupFor(q, shards)] = q
		}
	}
	for group, q := range queues {
		if group <= 2 {
			submitGatewayOpen(t, nodes[0], q, fmt.Sprintf("open:3:%d", boot3))
		}
		submitGatewayOpen(t, nodes[0], q, fmt.Sprintf("open:2:%d", boot2))
	}
	// Every node has verified node 3's boot by now: a few probe rounds.
	start := rounds.Load()
	require.Eventually(t, func() bool { return rounds.Load()-start >= 3*3 }, 5*time.Second, 10*time.Millisecond)

	require.NoError(t, nodes[2].Close())
	closed := rounds.Load()
	machine := func(node, group uint64) *gatewayTestMachine {
		machinesMu.Lock()
		defer machinesMu.Unlock()
		return machines[[2]uint64{node, group}]
	}
	down := fmt.Sprintf("3:%d", boot3)
	require.Eventually(t, func() bool {
		for group := uint64(1); group <= 2; group++ {
			m := machine(1, group)
			m.mu.Lock()
			n := m.downs[down]
			m.mu.Unlock()
			if n == 0 {
				return false
			}
		}
		return true
	}, 8*time.Second, 10*time.Millisecond)
	// Two live nodes count rounds: 2 a round. Two refusals, an election if
	// node 3 led, and a commit fit in 16 rounds; a sweep only every 5 s does
	// not.
	require.LessOrEqual(t, (rounds.Load()-closed)/2, int64(16), "rounds from the close to the commit")
	time.Sleep(4 * gatewayProbeInterval)
	for group := uint64(1); group <= shards; group++ {
		for _, node := range []uint64{1, 2} {
			m := machine(node, group)
			m.mu.Lock()
			want := map[bool]int{true: 1, false: 0}[group <= 2]
			require.Equal(t, want, m.downs[down], "node %d group %d: one proposal, by the leader only", node, group)
			require.Contains(t, m.open, fmt.Sprintf("open:2:%d", boot2), "node 2 is alive")
			require.Len(t, m.downs, map[bool]int{true: 1, false: 0}[group <= 2], "nothing else is down")
			m.mu.Unlock()
		}
	}
}

func submitGatewayOpen(t *testing.T, n *Node, q, open string) {
	t.Helper()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := n.Submit(ctx, q, []byte(open))
		return err == nil
	}, 8*time.Second, 20*time.Millisecond)
}
