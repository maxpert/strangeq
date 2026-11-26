//go:build unix

package main

import (
	"encoding/binary"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// Proofs: a fourth node joins a 3-node cluster that holds a
// large backlog, and the snapshot stream to it is interrupted mid-way.
//
// The joiner advertises a TCP proxy as its peer address, so every byte the
// shard leader streams to it passes through the test. The proxy gives the
// tests three things no production hook offers: an exact count of bytes sent
// to the joiner (to land the fault mid-stream), a rate limit (to widen that
// window on loopback), and a switch that cuts the link (the partition).
//
// Limitations: the joiner's SIGKILL is a real one (child process), but the
// leader kill uses the in-process Shutdown plus Node.Close, because the leader
// has to be observable through Node.LocalQueueShardStatus. The sender's
// snapshotsStreamed counter and ReportSnapshot calls are not reachable from
// this package, so "the sender aborted" is shown by its effects: the leader
// keeps its term, the joiner stays out of the voter set, and the stream is
// redone.

const (
	growQueue        = "grow"
	growBodySize     = 64 << 10
	growStreamRate   = 128 << 20 // proxy limit toward the joiner, bytes per second
	growFaultAtRatio = 0.30      // inject the fault once this share of the backlog is on the wire
	growJoiner       = 3         // index of the node that joins
)

type peerProxy struct {
	ln         net.Listener
	target     string
	toTarget   atomic.Int64
	fromTarget atomic.Int64
	accepted   atomic.Int64
	rate       atomic.Int64
	cut        atomic.Bool
	mu         sync.Mutex
	conns      map[net.Conn]struct{}
}

func newPeerProxy(t *testing.T, target string) *peerProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &peerProxy{ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	t.Cleanup(func() { _ = ln.Close(); p.sever() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return p
}

func (p *peerProxy) address() string { return p.ln.Addr().String() }

func (p *peerProxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cut.Load() {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *peerProxy) sever() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		_ = c.Close()
		delete(p.conns, c)
	}
}

// partition drops every live connection and refuses new ones until heal.
func (p *peerProxy) partition() {
	p.cut.Store(true)
	p.sever()
}

func (p *peerProxy) heal() { p.cut.Store(false) }

func (p *peerProxy) serve(client net.Conn) {
	p.accepted.Add(1)
	upstream, err := net.DialTimeout("tcp", p.target, 2*time.Second)
	if err != nil || !p.track(client) || !p.track(upstream) {
		_ = client.Close()
		if upstream != nil {
			_ = upstream.Close()
		}
		return
	}
	var once sync.Once
	closeBoth := func() { once.Do(func() { _ = client.Close(); _ = upstream.Close() }) }
	go func() { p.pipe(upstream, client, true); closeBoth() }()
	p.pipe(client, upstream, false)
	closeBoth()
}

func (p *peerProxy) pipe(dst, src net.Conn, toTarget bool) {
	buf := make([]byte, 64<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
			if !toTarget {
				p.fromTarget.Add(int64(n))
			} else {
				p.toTarget.Add(int64(n))
				if rate := p.rate.Load(); rate > 0 {
					time.Sleep(time.Duration(int64(n) * int64(time.Second) / rate))
				}
			}
		}
		if err != nil {
			return
		}
	}
}

type growCluster struct {
	t     *testing.T
	nodes []testClusterBroker
	proxy *peerProxy
	count int
	total int64
}

// newGrowCluster starts nodes 1-3, fills one queue with the backlog, and
// prepares (but does not start) node 4 behind the proxy.
func newGrowCluster(t *testing.T, assignments bool) *growCluster {
	t.Helper()
	if testing.Short() {
		t.Skip("grow-with-backlog proofs publish hundreds of MiB through three nodes")
	}
	p := &growCluster{t: t, count: backlogCount(8192, 32768)}
	p.total = int64(p.count) * growBodySize
	p.nodes = newTestCluster(t, 4, 3, 1)
	for i := range p.nodes {
		settings := &p.nodes[i].config.Cluster
		settings.ExperimentalAssignments = assignments
		settings.ExperimentalReplicaBodies = assignments
	}
	joiner := &p.nodes[growJoiner].config.Cluster
	p.proxy = newPeerProxy(t, joiner.PeerAddress)
	joiner.PeerListen = joiner.PeerAddress
	joiner.PeerAddress = p.proxy.address()
	p.proxy.rate.Store(growStreamRate)
	for i := range growJoiner {
		_, err := openCluster(p.nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range growJoiner {
		p.nodes[i].start(t, false)
	}
	publisher := openClusterChannel(t, waitQueue(t, &p.nodes[0], growQueue, false))
	began := time.Now()
	acked, nacked := publishBacklog(t, publisher, growQueue, growBodySize, p.count)
	require.Zero(t, nacked)
	require.Equal(t, p.count, acked)
	waitClusterQueueDepth(t, &p.nodes[0], growQueue, uint64(p.count), 0)
	t.Logf("prefill: %d x %d KiB = %d MiB in %v", p.count, growBodySize>>10, p.total>>20, time.Since(began).Round(time.Millisecond))
	return p
}

// tryLeader returns the shard leader's own status when the live original nodes agree on one.
func (p *growCluster) tryLeader(alive []int) (int, clusterraft.Status, bool) {
	var leader uint64
	for _, i := range alive {
		s, _, ok := p.nodes[i].node.LocalQueueShardStatus(growQueue)
		if !ok || s.Leader == 0 || int(s.Leader)-1 >= growJoiner || !contains(alive, int(s.Leader)-1) {
			return 0, clusterraft.Status{}, false
		}
		if leader != 0 && leader != s.Leader {
			return 0, clusterraft.Status{}, false
		}
		leader = s.Leader
	}
	index := int(leader) - 1
	status, _, ok := p.nodes[index].node.LocalQueueShardStatus(growQueue)
	return index, status, ok && status.Leader == leader
}

func (p *growCluster) leaderStatus(alive ...int) (int, clusterraft.Status) {
	p.t.Helper()
	var index int
	var status clusterraft.Status
	require.Eventually(p.t, func() bool {
		var ok bool
		index, status, ok = p.tryLeader(alive)
		return ok
	}, 30*time.Second, 20*time.Millisecond, "the live original nodes must agree on a live leader")
	return index, status
}

func contains(xs []int, x int) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func isVoter(s clusterraft.Status, id uint64) bool {
	for _, v := range s.Voters {
		if v == id {
			return true
		}
	}
	return false
}

// waitMidStream returns once the proxy has carried ratio of the backlog, and
// fails if the stream had already (nearly) finished: the fault would not be
// mid-stream.
func (p *growCluster) waitMidStream(ratio float64) (sent int64, since time.Duration) {
	p.t.Helper()
	began := time.Now()
	goal := int64(float64(p.total) * ratio)
	deadline := time.Now().Add(2 * time.Minute)
	for {
		sent = p.proxy.toTarget.Load()
		if sent >= goal {
			break
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("only %d of %d MiB reached the joiner within 2m (proxy: %d conns, %d bytes back)", sent>>20, p.total>>20, p.proxy.accepted.Load(), p.proxy.fromTarget.Load())
		}
		time.Sleep(time.Millisecond)
	}
	require.Less(p.t, float64(sent), 0.9*float64(p.total), "the stream was nearly done before the fault could be injected")
	return sent, time.Since(began)
}

// waitJoined waits for the shard leader to list the joiner as a voter.
func (p *growCluster) waitJoined(alive ...int) {
	p.t.Helper()
	require.Eventually(p.t, func() bool {
		_, s, ok := p.tryLeader(alive)
		return ok && isVoter(s, uint64(growJoiner+1))
	}, 4*time.Minute, 100*time.Millisecond, "the joiner must finish its install and be promoted to voter")
}

// drainFrom reads the whole backlog through one node's consumer and checks
// every body in full, with no duplicate and no loss.
func (p *growCluster) drainFrom(broker *testClusterBroker) {
	p.t.Helper()
	ch := openClusterChannel(p.t, waitQueue(p.t, broker, growQueue, true))
	require.NoError(p.t, ch.Qos(256, 0, false))
	deliveries, err := ch.Consume(growQueue, "grow-consumer", false, false, false, false, nil)
	require.NoError(p.t, err)
	seen := make([]bool, p.count)
	idle := time.NewTimer(time.Minute)
	defer idle.Stop()
	want := make([]byte, growBodySize)
	began := time.Now()
	for got := 0; got < p.count; {
		select {
		case d, ok := <-deliveries:
			require.True(p.t, ok, "consumer closed after %d of %d", got, p.count)
			require.Len(p.t, d.Body, growBodySize)
			seq := binary.BigEndian.Uint64(d.Body)
			require.Less(p.t, seq, uint64(p.count))
			require.Equal(p.t, backlogBody(want, seq), d.Body, "body %d corrupted", seq)
			require.False(p.t, seen[seq], "duplicate message %d", seq)
			seen[seq] = true
			got++
			idle.Reset(time.Minute)
			if got%128 == 0 || got == p.count {
				require.NoError(p.t, d.Ack(true))
			}
		case <-idle.C:
			p.t.Fatalf("no delivery for 1m after %d of %d messages", got, p.count)
		}
	}
	p.t.Logf("drained %d messages from node %d, every body verified, in %v", p.count, broker.config.Cluster.NodeID, time.Since(began).Round(time.Millisecond))
}

// waitJoinerCaughtUp checks, in process, that the joiner's own replica has
// applied what the leader has, then returns its status.
func (p *growCluster) waitJoinerCaughtUp(alive ...int) {
	p.t.Helper()
	require.Eventually(p.t, func() bool {
		_, leader, found := p.tryLeader(alive)
		joiner, _, ok := p.nodes[growJoiner].node.LocalQueueShardStatus(growQueue)
		return found && ok && joiner.Applied != 0 && joiner.Applied+64 >= leader.Commit
	}, 2*time.Minute, 50*time.Millisecond, "the joiner's replica must apply the leader's log")
}

// assertJoinerNotInstalled fails if the joiner already holds applied state.
func (p *growCluster) assertJoinerNotInstalled(alive ...int) {
	p.t.Helper()
	if s, _, ok := p.nodes[growJoiner].node.LocalQueueShardStatus(growQueue); ok {
		require.Zero(p.t, s.Applied, "the joiner had applied state before the fault, so the fault was not mid-install")
	}
	_, leader := p.leaderStatus(alive...)
	require.False(p.t, isVoter(leader, uint64(growJoiner+1)), "the joiner was already a voter before the fault")
}

// TestGrowWithBacklogSurvivesKills grows a cluster from 3 to 4 nodes with a
// large backlog and SIGKILLs the new node, then separately the leader,
// mid-stream. Both run with assignments and replica
// bodies on, so the drain on the new node uses borrowed assignments whose
// bodies are found by (index, term) in a journal that came from a streamed install.
func TestGrowWithBacklogSurvivesKills(t *testing.T) {
	t.Run("SIGKILL new node", func(t *testing.T) {
		p := newGrowCluster(t, true)
		cfg := p.nodes[growJoiner].config
		_, port, err := net.SplitHostPort(cfg.Network.Address)
		require.NoError(t, err)
		cfg.Network.Port, err = strconv.Atoi(port)
		require.NoError(t, err)
		path := filepath.Join(t.TempDir(), "joiner.yaml")
		require.NoError(t, cfg.Save(path))

		child := startGrowChild(t, path)
		sent, took := p.waitMidStream(growFaultAtRatio)
		child.sigkill(t)
		p.t.Logf("SIGKILL of the joiner after %d MiB of %d MiB reached it (%v after the proxy saw the first byte)", sent>>20, p.total>>20, took.Round(time.Millisecond))
		_, leader := p.leaderStatus(0, 1, 2)
		require.False(t, isVoter(leader, uint64(growJoiner+1)), "the install had already finished when the joiner was killed")
		killedAt := p.proxy.toTarget.Load()

		restarted := time.Now()
		child = startGrowChild(t, path)
		p.waitJoined(0, 1, 2)
		t.Logf("restarted joiner installed and promoted in %v; the proxy carried %d MiB more after the kill", time.Since(restarted).Round(time.Millisecond), (p.proxy.toTarget.Load()-killedAt)>>20)
		p.drainFrom(&testClusterBroker{config: cfg})
		for i := range growJoiner {
			waitClusterQueueDepth(t, &p.nodes[i], growQueue, 0, 0)
		}
		child.sigkill(t)
	})

	t.Run("kill leader", func(t *testing.T) {
		p := newGrowCluster(t, true)
		p.nodes[growJoiner].start(t, false)
		sent, took := p.waitMidStream(growFaultAtRatio)
		old, before := p.leaderStatus(0, 1, 2)
		p.assertJoinerNotInstalled(0, 1, 2)
		p.nodes[old].close(t)
		t.Logf("killed leader node %d (term %d) after %d MiB of %d MiB reached the joiner (%v)", old+1, before.Term, sent>>20, p.total>>20, took.Round(time.Millisecond))
		killedAt := p.proxy.toTarget.Load()

		survivors := []int{0, 1, 2}
		survivors = append(survivors[:old], survivors[old+1:]...)
		now, after := p.leaderStatus(survivors...)
		require.NotEqual(t, old, now)
		require.Greater(t, after.Term, before.Term)
		restarted := time.Now()
		p.waitJoined(survivors...)
		p.waitJoinerCaughtUp(survivors...)
		again := p.proxy.toTarget.Load() - killedAt
		t.Logf("new leader node %d (term %d) re-streamed %d MiB; joiner installed and promoted in %v", now+1, after.Term, again>>20, time.Since(restarted).Round(time.Millisecond))
		p.drainFrom(&p.nodes[growJoiner])
		for _, i := range survivors {
			waitClusterQueueDepth(t, &p.nodes[i], growQueue, 0, 0)
		}
		waitClusterQueueDepth(t, &p.nodes[growJoiner], growQueue, 0, 0)
	})
}

// TestStreamAbortThenFreshInstall starts a stream, then cuts the sender off
// (partition) or changes the leader. The stream must not be mistaken for a dead peer, stale staging
// must not survive, and the install that follows must succeed with intact data.
func TestStreamAbortThenFreshInstall(t *testing.T) {
	t.Run("partition sender", func(t *testing.T) {
		p := newGrowCluster(t, false)
		p.nodes[growJoiner].start(t, false)
		sent, took := p.waitMidStream(growFaultAtRatio)
		leaderIndex, before := p.leaderStatus(0, 1, 2)
		p.assertJoinerNotInstalled(0, 1, 2)
		p.proxy.partition()
		t.Logf("partitioned leader node %d from the joiner after %d MiB of %d MiB (%v)", leaderIndex+1, sent>>20, p.total>>20, took.Round(time.Millisecond))

		// The sender gives up on the stream while cut off. The failure is the
		// stream's, not the cluster's: no election, no membership change, and
		// the joiner holds no installed state.
		time.Sleep(2 * time.Second)
		frozen := p.proxy.toTarget.Load()
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			index, s := p.leaderStatus(0, 1, 2)
			require.Equal(t, leaderIndex, index, "a failed stream must not move leadership")
			require.Equal(t, before.Term, s.Term, "a failed stream must not trigger an election")
			require.False(t, isVoter(s, uint64(growJoiner+1)))
			joiner, _, ok := p.nodes[growJoiner].node.LocalQueueShardStatus(growQueue)
			require.True(t, !ok || joiner.Applied == 0, "the joiner must not install a partial stream")
			time.Sleep(200 * time.Millisecond)
		}
		require.Equal(t, frozen, p.proxy.toTarget.Load(), "nothing may reach the joiner while partitioned")

		p.proxy.heal()
		healed := time.Now()
		p.waitJoined(0, 1, 2)
		p.waitJoinerCaughtUp(0, 1, 2)
		index, after := p.leaderStatus(0, 1, 2)
		require.Equal(t, leaderIndex, index)
		require.Equal(t, before.Term, after.Term, "the partition of one learner's stream must not change the term")
		t.Logf("after healing, the install finished in %v; the proxy carried %d MiB since the cut", time.Since(healed).Round(time.Millisecond), (p.proxy.toTarget.Load()-frozen)>>20)
		p.drainFrom(&p.nodes[growJoiner])
		for i := range 3 {
			waitClusterQueueDepth(t, &p.nodes[i], growQueue, 0, 0)
		}
	})

	t.Run("leader change", func(t *testing.T) {
		p := newGrowCluster(t, false)
		p.nodes[growJoiner].start(t, false)
		sent, took := p.waitMidStream(growFaultAtRatio)
		old, before := p.leaderStatus(0, 1, 2)
		p.assertJoinerNotInstalled(0, 1, 2)
		p.nodes[old].close(t)
		t.Logf("stopped leader node %d (term %d) after %d MiB of %d MiB reached the joiner (%v)", old+1, before.Term, sent>>20, p.total>>20, took.Round(time.Millisecond))
		killedAt := p.proxy.toTarget.Load()

		survivors := []int{0, 1, 2}
		survivors = append(survivors[:old], survivors[old+1:]...)
		now, after := p.leaderStatus(survivors...)
		require.NotEqual(t, old, now)
		require.Greater(t, after.Term, before.Term)
		p.waitJoined(survivors...)
		p.waitJoinerCaughtUp(survivors...)

		// Staging from the old leader is for a different sender and term, so the
		// new leader has to send the whole body set again rather than resume.
		again := p.proxy.toTarget.Load() - killedAt
		require.GreaterOrEqual(t, float64(again), 0.9*float64(p.total), "a new leader must stream afresh, not resume the dead sender's staging")
		t.Logf("new leader node %d (term %d) streamed %d MiB afresh", now+1, after.Term, again>>20)
		p.drainFrom(&p.nodes[growJoiner])
		waitClusterQueueDepth(t, &p.nodes[growJoiner], growQueue, 0, 0)
		for _, i := range survivors {
			waitClusterQueueDepth(t, &p.nodes[i], growQueue, 0, 0)
		}
	})
}

type growChild struct {
	cmd  *exec.Cmd
	log  string
	done bool
}

// startGrowChild runs the production entry point in a child process, as
// TestProcessDurabilityCLIChild does, so that it can be SIGKILLed.
func startGrowChild(t *testing.T, settings string) *growChild {
	t.Helper()
	executable, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(executable, "-test.run=^TestProcessDurabilityCLIChild$")
	cmd.Env = append(os.Environ(), processDurabilityCLIConfig+"="+settings)
	output, err := os.CreateTemp(filepath.Dir(settings), "joiner-*.log")
	require.NoError(t, err)
	defer output.Close()
	cmd.Stdout, cmd.Stderr = output, output
	require.NoError(t, cmd.Start())
	c := &growChild{cmd: cmd, log: output.Name()}
	t.Cleanup(func() { c.sigkill(t) })
	return c
}

func (c *growChild) sigkill(t *testing.T) {
	t.Helper()
	if c.done {
		return
	}
	c.done = true
	killErr := c.cmd.Process.Signal(syscall.SIGKILL)
	waitErr := c.cmd.Wait()
	if t.Failed() {
		if log, err := os.ReadFile(c.log); err == nil {
			t.Log(string(log[max(0, len(log)-8192):]))
		}
	}
	if errors.Is(killErr, os.ErrProcessDone) {
		return
	}
	require.NoError(t, killErr)
	var exit *exec.ExitError
	require.ErrorAs(t, waitErr, &exit)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	require.True(t, status.Signaled() && status.Signal() == syscall.SIGKILL, "the joiner must die by SIGKILL, not exit: %v", waitErr)
}
