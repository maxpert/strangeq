package cluster

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func raftSendTestAppend(previous uint64) *pb.Message {
	logTerm := uint64(2)
	if previous == 1 {
		logTerm = 1
	}
	return &pb.Message{
		Type: pb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(2)),
		Index: new(previous), LogTerm: new(logTerm), Commit: new(previous),
		Entries: []*pb.Entry{{Type: pb.EntryNormal.Enum(), Index: new(previous + 1), Term: new(uint64(2))}},
	}
}

func raftSendTestSnapshot(index uint64) *pb.Message {
	return &pb.Message{
		Type: pb.MsgSnap.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(2)),
		Snapshot: &pb.Snapshot{
			Metadata: &pb.SnapshotMetadata{
				Index: new(index), Term: new(uint64(2)), ConfState: &pb.ConfState{Voters: []uint64{1, 2}},
			},
			Data: []byte("snapshot state"),
		},
	}
}

// raftLanePeer is the receiving end of the lane tests: it records the index
// of every message a stream hands over, in order, per group.
type raftLanePeer struct {
	routingPeer
	frame  func(group uint64, messages []*pb.Message) error
	status func() []byte

	mu  sync.Mutex
	got map[uint64][]uint64
}

func (p *raftLanePeer) RaftStreamOpen(uint64, uint64) error { return nil }
func (p *raftLanePeer) PressureStatus() []byte {
	if p.status == nil {
		return nil
	}
	return p.status()
}
func (p *raftLanePeer) RaftStream(_ context.Context, _, group uint64, messages []*pb.Message) error {
	if p.frame != nil {
		if err := p.frame(group, messages); err != nil {
			return err
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.got == nil {
		p.got = make(map[uint64][]uint64)
	}
	for _, message := range messages {
		p.got[group] = append(p.got[group], message.GetIndex())
	}
	return nil
}

func (p *raftLanePeer) seen(group uint64) []uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]uint64(nil), p.got[group]...)
}

type raftLaneReports struct {
	mu     sync.Mutex
	groups map[uint64]int
}

func (r *raftLaneReports) count(group uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.groups[group]
}

// startRaftLaneNode returns a sending node whose peer 2 is a server in front
// of receiver, reached through via when it is set.
func startRaftLaneNode(t *testing.T, receiver *raftLanePeer, age time.Duration, via func(target string) string) (*Node, *clusterwire.Server, *raftLaneReports) {
	t.Helper()
	cfg := clusterwire.Config{
		Listen: "127.0.0.1:0", ClusterID: "raft-lanes", AllowInsecure: true,
		Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
	}
	server, err := clusterwire.NewServer(cfg, receiver)
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Close(ctx)
	})
	client, err := clusterwire.NewClient(cfg)
	require.NoError(t, err)
	target := server.Addr().String()
	if via != nil {
		target = via(target)
	}
	reports := &raftLaneReports{groups: make(map[uint64]int)}
	ctx, cancel := context.WithCancel(context.Background())
	node := &Node{cfg: Config{Peer: Peer{ID: 1}}, client: client, ctx: ctx, cancel: cancel, streamUnackedAge: age,
		lanes: make(map[uint64][raftDataLanes + 1]chan packet)}
	node.observeSend = func(group, _ uint64, snapshot, ok bool) {
		if !snapshot && !ok {
			reports.mu.Lock()
			reports.groups[group]++
			reports.mu.Unlock()
		}
	}
	node.current.Store(&view{Nodes: []Peer{{1, "127.0.0.1:1"}, {2, target}}})
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	return node, server, reports
}

func raftLaneAppend(index uint64, size int) *pb.Message {
	message := raftSendTestAppend(index)
	message.Index = new(index)
	message.Entries[0].Data = make([]byte, size)
	return message
}

// A receiver that stops taking frames stops the lane at its window: what is
// written and unacknowledged stays bounded, the queue behind it fills until
// send refuses, and on release everything arrives once, in order.
func TestRaftLaneHoldsItsWindowAgainstAStalledReceiver(t *testing.T) {
	gate := make(chan struct{})
	receiver := &raftLanePeer{frame: func(uint64, []*pb.Message) error { <-gate; return nil }}
	node, _, reports := startRaftLaneNode(t, receiver, time.Minute, nil)
	const size = 300 << 10
	var sent, charged int64
	deadline := time.Now().Add(10 * time.Second)
	for refused := 0; refused < 50 && time.Now().Before(deadline); {
		message := raftLaneAppend(uint64(sent), size)
		if node.send(1, message) != nil {
			refused++
			time.Sleep(2 * time.Millisecond)
			continue
		}
		sent++
		charged += int64(proto.Size(message))
	}
	require.Greater(t, sent, int64(100), "the queue must take a burst")
	written := node.streamsOut[1].Bytes.Load()
	require.LessOrEqual(t, written, uint64(raftStreamWindow+2*size),
		"the lane wrote past its window while nothing was acknowledged")
	require.Equal(t, charged, node.sendBytes.Load(), "a written frame keeps its charge until it is acknowledged")
	close(gate)
	require.Eventually(t, func() bool { return int64(len(receiver.seen(1))) == sent }, 20*time.Second, 5*time.Millisecond)
	for i, index := range receiver.seen(1) {
		require.Equal(t, uint64(i), index, "message out of order")
	}
	require.Eventually(t, func() bool { return node.sendBytes.Load() == 0 }, 10*time.Second, time.Millisecond)
	require.Zero(t, reports.count(1))
	out := node.streamsOut[1].Snapshot()
	require.Equal(t, out.Frames+2, out.IO, "one socket write per frame, plus the request and the proof of the handshake")
}

// When a stream dies, every group with an unacknowledged frame on it hears of
// it exactly once, not only the group of the newest or oldest frame.
func TestRaftLaneReportsEveryGroupOfALostStream(t *testing.T) {
	const first, second = 1, 1 + raftDataLanes // one lane
	entered, gate := make(chan struct{}, 8), make(chan struct{})
	receiver := &raftLanePeer{frame: func(uint64, []*pb.Message) error { entered <- struct{}{}; <-gate; return nil }}
	node, server, reports := startRaftLaneNode(t, receiver, time.Minute, nil)
	for i, group := range []uint64{first, second, first, second, first} {
		require.NoError(t, node.send(group, raftLaneAppend(uint64(i), 10)))
	}
	<-entered
	require.Eventually(t, func() bool { return node.streamsOut[1].Frames.Load() >= 2 }, 10*time.Second, time.Millisecond)
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Close(ctx)
	}()
	require.Eventually(t, func() bool { return reports.count(first) >= 1 && reports.count(second) >= 1 },
		10*time.Second, time.Millisecond, "a group that lost frames was not told")
	close(gate)
	<-closed
	require.Eventually(t, func() bool { return node.sendBytes.Load() == 0 }, 10*time.Second, time.Millisecond)
	require.Equal(t, 1, reports.count(first), "once per affected group")
	require.Equal(t, 1, reports.count(second), "once per affected group")
}

// A refusal is reported for its own group, once, and costs the lane's other
// group nothing.
func TestRaftLaneRefusalReportsOnlyItsGroup(t *testing.T) {
	const refusedGroup, other = 1, 1 + raftDataLanes
	var refusals atomic.Int64
	receiver := &raftLanePeer{frame: func(group uint64, messages []*pb.Message) error {
		if group == refusedGroup && messages[0].GetIndex() == 0 {
			refusals.Add(1)
			return errors.New("busy")
		}
		return nil
	}}
	node, _, reports := startRaftLaneNode(t, receiver, time.Minute, nil)
	require.NoError(t, node.send(refusedGroup, raftLaneAppend(0, 10)))
	for i := range uint64(20) {
		require.NoError(t, node.send(other, raftLaneAppend(i, 10)))
	}
	require.Eventually(t, func() bool { return reports.count(refusedGroup) == 1 }, 10*time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return len(receiver.seen(other)) == 20 }, 10*time.Second, time.Millisecond)
	// The lane read the NACK, so the group's next frame is handled.
	require.NoError(t, node.send(refusedGroup, raftLaneAppend(7, 10)))
	require.Eventually(t, func() bool { return len(receiver.seen(refusedGroup)) == 1 }, 10*time.Second, time.Millisecond)
	require.Equal(t, []uint64{7}, receiver.seen(refusedGroup))
	require.Equal(t, int64(1), refusals.Load())
	require.Equal(t, 1, reports.count(refusedGroup))
	require.Zero(t, reports.count(other), "the other group lost nothing")
	require.Equal(t, uint64(1), node.streamsOut[1].Nacks.Load())
	require.Eventually(t, func() bool { return node.sendBytes.Load() == 0 }, 10*time.Second, time.Millisecond)
}

// A refused append costs Raft one probe, never a spin. A follower that
// refuses every frame of its group is sent the refused append once and then
// only heartbeats, however much is proposed and however many heartbeats it
// refuses; one that answers heartbeats while it refuses appends is probed
// once per answered heartbeat. The test plays the follower of a two-voter
// group: it grants the votes, then answers nothing, so nothing commits and
// no checkpoint turns a probe into a snapshot. The leader's clock is the
// test's own (TickInterval < 0), it stays under the ten ticks after which
// CheckQuorum would end the leadership, and the lane keeps a group's frames
// in order, so the arrival of a heartbeat orders every frame sent before
// it: every count is exact.
func TestRaftRefusalProbesOncePerHeartbeat(t *testing.T) {
	const group, proposals = 1, 8
	const (
		electing = iota
		refusing
		answering
	)
	var mu sync.Mutex
	var appends, heartbeats int
	mode := electing
	votes := make(chan *pb.Message, 2)
	receiver := &raftLanePeer{frame: func(_ uint64, messages []*pb.Message) error {
		mu.Lock()
		defer mu.Unlock()
		refuse := mode == refusing
		for _, message := range messages {
			switch message.GetType() {
			case pb.MsgPreVote, pb.MsgVote:
				votes <- message
			case pb.MsgApp:
				if len(message.GetEntries()) != 0 {
					appends++
					refuse = true
				}
			case pb.MsgHeartbeat:
				heartbeats++
			}
		}
		if refuse {
			return errors.New("busy")
		}
		return nil
	}}
	counts := func() (int, int) {
		mu.Lock()
		defer mu.Unlock()
		return appends, heartbeats
	}
	setMode := func(m int) {
		mu.Lock()
		defer mu.Unlock()
		mode = m
	}
	node, _, reports := startRaftLaneNode(t, receiver, time.Minute, nil)
	g, err := clusterraft.Open(clusterraft.Config{ID: 1, GroupID: group, Dir: t.TempDir(), Peers: []uint64{1, 2},
		Machine: nopMachine{}, TickInterval: -1, Send: func(msg *pb.Message) error { return node.send(group, msg) }})
	require.NoError(t, err)
	// node.Close closes the group.
	node.groups = map[uint64]*clusterraft.Group{group: g}
	// A hang guard: nothing below waits on a clock.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// grant answers the next vote request, in mode from then on.
	grant := func(resp pb.MessageType, then int) {
		t.Helper()
		select {
		case request := <-votes:
			setMode(then)
			require.NoError(t, g.Step(ctx, &pb.Message{Type: resp.Enum(), From: new(uint64(2)), To: new(uint64(1)),
				Term: new(request.GetTerm())}))
		case <-ctx.Done():
			t.Fatal("no vote was requested")
		}
	}
	require.NoError(t, g.Campaign(ctx))
	grant(pb.MsgPreVoteResp, electing)
	// The new leader's first append, its empty entry, is the first frame
	// the follower refuses.
	grant(pb.MsgVoteResp, refusing)
	require.Eventually(t, func() bool { return g.Leader() == 1 }, 10*time.Second, time.Millisecond)
	propose := func() {
		t.Helper()
		for range proposals {
			_, err := g.ProposeAsync(ctx, []byte("entry"))
			require.NoError(t, err)
		}
	}
	// heartbeat ticks the leader's clock until one more heartbeat arrives.
	heartbeat := func() {
		t.Helper()
		_, before := counts()
		for range 2 { // clusterraft's heartbeatTick
			require.NoError(t, g.Tick(ctx))
		}
		require.Eventually(t, func() bool { _, got := counts(); return got == before+1 }, 10*time.Second, time.Millisecond,
			"two ticks sent no heartbeat")
	}
	// refusedHeartbeat is heartbeat while the follower refuses it. The peer
	// counts the heartbeat inside frame, before the sender reads the refusal
	// and reports it, so it also waits for that report.
	refusedHeartbeat := func() {
		t.Helper()
		before := reports.count(group)
		heartbeat()
		require.Eventually(t, func() bool { return reports.count(group) > before }, 10*time.Second, time.Millisecond,
			"a refused heartbeat was not reported")
		require.Equal(t, before+1, reports.count(group), "a refused heartbeat is reported once")
	}

	require.Eventually(t, func() bool { got, _ := counts(); return got >= 1 && reports.count(group) >= 1 },
		10*time.Second, time.Millisecond, "the leader's first append was not refused and reported")
	for range 3 {
		propose()
		refusedHeartbeat()
	}
	got, _ := counts()
	require.Equal(t, 1, got, "a refused append was sent again with no heartbeat answered")
	require.Equal(t, 4, reports.count(group), "each refused frame is reported once: the append and three heartbeats")

	// The follower now answers heartbeats and still refuses appends.
	setMode(answering)
	for round := range 3 {
		heartbeat()
		require.NoError(t, g.Step(ctx, &pb.Message{Type: pb.MsgHeartbeatResp.Enum(), From: new(uint64(2)), To: new(uint64(1)),
			Term: new(g.Status().Term)}))
		// The probe's refusal is read and reported before the next probe is
		// written, or the peer would discard that one as sent behind it.
		require.Eventually(t, func() bool { got, _ := counts(); return got >= 2+round && reports.count(group) >= 5+round },
			10*time.Second, time.Millisecond, "an answered heartbeat was not followed by a refused probe")
		propose()
	}
	heartbeat()
	got, _ = counts()
	require.Equal(t, 4, got, "one probe per answered heartbeat, whatever was proposed between them")
	require.Equal(t, 7, reports.count(group), "each refused probe is reported once")
}

// raftLaneRelay forwards TCP both ways until frozen: then it keeps every
// connection open and silent, as a partition without a reset does.
type raftLaneRelay struct {
	listener net.Listener
	target   string
	frozen   atomic.Bool
	// ended counts the swallowed connections that their dialer closed.
	ended atomic.Int64
	mu    sync.Mutex
	conns []net.Conn
}

func (r *raftLaneRelay) serve() {
	for {
		conn, err := r.listener.Accept()
		if err != nil {
			return
		}
		upstream, err := net.Dial("tcp", r.target)
		if err != nil {
			conn.Close()
			continue
		}
		r.mu.Lock()
		r.conns = append(r.conns, conn, upstream)
		r.mu.Unlock()
		pipe := func(dst, src net.Conn) {
			buffer := make([]byte, 64<<10)
			for {
				n, err := src.Read(buffer)
				if err != nil {
					dst.Close()
					return
				}
				if r.frozen.Load() {
					_, _ = io.Copy(io.Discard, src) // swallow: no reset, no delivery
					if src == conn {
						r.ended.Add(1)
					}
					return
				}
				if _, err := dst.Write(buffer[:n]); err != nil {
					return
				}
			}
		}
		go pipe(upstream, conn)
		go pipe(conn, upstream)
	}
}

func (r *raftLaneRelay) close() {
	r.listener.Close()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, conn := range r.conns {
		conn.Close()
	}
}

// openFiles counts the process's open file descriptors.
func openFiles(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/dev/fd")
	require.NoError(t, err)
	return len(entries)
}

// A partition that resets nothing leaves a one-way stream with no reply to
// time out on. The lane declares it dead by the age of its oldest
// unacknowledged frame, tells Raft, and redials once the path heals; five
// rounds leave no goroutine and no file descriptor behind.
func TestRaftLaneDeclaresASilentStreamDead(t *testing.T) {
	require.Equal(t, 1500*time.Millisecond, raftStreamUnackedAge)
	const age = 200 * time.Millisecond
	receiver := &raftLanePeer{}
	relay := &raftLaneRelay{}
	node, _, reports := startRaftLaneNode(t, receiver, age, func(target string) string {
		var err error
		relay.listener, err = net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		relay.target = target
		go relay.serve()
		t.Cleanup(relay.close)
		return relay.listener.Addr().String()
	})
	deliver := func(index uint64) {
		t.Helper()
		require.Eventually(t, func() bool {
			_ = node.send(1, raftLaneAppend(index, 10))
			time.Sleep(20 * time.Millisecond)
			seen := receiver.seen(1)
			return len(seen) != 0 && seen[len(seen)-1] == index
		}, 10*time.Second, time.Millisecond, "the lane did not redial after the path healed")
	}
	deliver(1)
	base, files := runtime.NumGoroutine(), openFiles(t)
	for round := range uint64(5) {
		relay.frozen.Store(true)
		reported := reports.count(1)
		require.NoError(t, node.send(1, raftLaneAppend(100+round, 10)))
		require.Eventually(t, func() bool { return reports.count(1) > reported }, 10*time.Second, time.Millisecond,
			"a silent stream was never declared dead")
		// The path is still silent and nothing else will end the stream:
		// the lane itself closes the connection it gave up on.
		require.Eventually(t, func() bool { return relay.ended.Load() == int64(round)+1 }, 10*time.Second, time.Millisecond,
			"the lane kept the connection of a stream it declared dead")
		relay.frozen.Store(false)
		deliver(200 + round)
	}
	require.Eventually(t, func() bool { return node.sendBytes.Load() == 0 }, 10*time.Second, time.Millisecond)
	// Nobody helps the dead streams end: the relay still holds its side of
	// each. The lane closed its connection, which ends its ACK reader and
	// the relay's copy toward the peer; the peer closed the stream it
	// replaced, which ends the copy back.
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= base+4 }, 10*time.Second, 10*time.Millisecond,
		"dead streams left goroutines behind: %d before, %d now", base, runtime.NumGoroutine())
	relay.mu.Lock()
	for _, conn := range relay.conns[:len(relay.conns)-2] {
		conn.Close()
	}
	relay.mu.Unlock()
	// One stream was open at the start and one is open now: the lane closed
	// its five dead connections and the server closed the five it replaced.
	require.Eventually(t, func() bool { return openFiles(t) <= files }, 10*time.Second, 10*time.Millisecond,
		"dead streams left connections open: %d files before, %d now", files, openFiles(t))
}

// A peer that restarts takes its streams with it. The lane hears of each
// death from the stream itself, long before the age rule, reports the frame
// it lost, and opens exactly one new stream per restart; five restarts leave
// no goroutine, no file descriptor and no send charge behind.
func TestRaftLaneFollowsAPeerThroughFiveRestarts(t *testing.T) {
	receiver := &raftLanePeer{}
	node, server, reports := startRaftLaneNode(t, receiver, time.Minute, nil)
	address := server.Addr().String()
	deliver := func(index uint64) {
		t.Helper()
		require.Eventually(t, func() bool {
			_ = node.send(1, raftLaneAppend(index, 10))
			time.Sleep(20 * time.Millisecond)
			seen := receiver.seen(1)
			return len(seen) != 0 && seen[len(seen)-1] == index
		}, 10*time.Second, time.Millisecond, "the lane did not reach the restarted peer")
	}
	deliver(1)
	base, files := runtime.NumGoroutine(), openFiles(t)
	for round := range uint64(5) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		require.NoError(t, server.Close(ctx))
		cancel()
		// Lost whichever way it goes: written to the dead stream, or dropped
		// because nothing listens. With a one-minute age rule only the
		// stream's own end can report it this soon.
		reported := reports.count(1)
		require.NoError(t, node.send(1, raftLaneAppend(100+round, 10)))
		require.Eventually(t, func() bool { return reports.count(1) > reported }, 10*time.Second, time.Millisecond,
			"a frame sent to a dead peer was not reported lost")
		cfg := clusterwire.Config{
			Listen: address, ClusterID: "raft-lanes", AllowInsecure: true,
			Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
		}
		var err error
		server, err = clusterwire.NewServer(cfg, receiver)
		require.NoError(t, err)
		require.NoError(t, server.Start())
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = server.Close(ctx)
		})
		deliver(200 + round)
		require.Equal(t, 2+round, node.streamsOut[1].Opens.Load(), "one stream per restart")
	}
	for _, index := range receiver.seen(1) {
		require.NotContains(t, []uint64{100, 101, 102, 103, 104}, index, "a frame sent to a dead peer was delivered")
	}
	require.Eventually(t, func() bool { return node.sendBytes.Load() == 0 }, 10*time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= base+2 }, 10*time.Second, 10*time.Millisecond,
		"restarts left goroutines behind: %d before, %d now", base, runtime.NumGoroutine())
	require.Eventually(t, func() bool { return openFiles(t) <= files }, 10*time.Second, 10*time.Millisecond,
		"restarts left connections open: %d files before, %d now", files, openFiles(t))
}

// The status of an ACK is paired with the debit base read before the frame
// at its cursor was written, never with a newer one: a status must not be
// credited with bytes the peer had not seen when it produced it.
func TestRaftLanePairsAStatusWithTheBaseOfItsCursor(t *testing.T) {
	receiver := &raftLanePeer{status: func() []byte { return encodePressureStatus(true, true, 64<<20, 1) }}
	entered, gate := make(chan struct{}, 8), make(chan struct{})
	receiver.frame = func(uint64, []*pb.Message) error { entered <- struct{}{}; <-gate; return nil }
	node, _, _ := startRaftLaneNode(t, receiver, time.Minute, nil)
	state := node.pressure.peer(2)
	state.debited.Store(100)
	require.NoError(t, node.send(1, raftLaneAppend(0, 10)))
	<-entered // frame 0 was written with base 100 and is not yet acknowledged
	state.debited.Store(5000)
	close(gate)
	require.Eventually(t, func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return !state.status.at.IsZero()
	}, 10*time.Second, time.Millisecond, "the ACK's status was not recorded")
	state.mu.Lock()
	defer state.mu.Unlock()
	require.Equal(t, int64(100), state.status.base, "the status must carry the base of the frame it answers")
	require.True(t, state.status.pressured)
	require.Equal(t, int32(1), node.pressure.pressuredPeers.Load(), "a pressured ACK raises the fast path at once")
}

// A stream is admitted only to this node from an enrolled peer, and a frame
// ends it when its sender left the membership or a message claims another
// sender; the activation gate refuses both until the endpoint is published.
func TestRaftStreamIdentityChecks(t *testing.T) {
	node := &Node{cfg: Config{Peer: Peer{ID: 2}}, groups: map[uint64]*clusterraft.Group{}}
	node.current.Store(&view{Nodes: []Peer{{1, "127.0.0.1:1"}, {2, "127.0.0.1:2"}}})
	require.NoError(t, node.RaftStreamOpen(1, 2))
	require.Error(t, node.RaftStreamOpen(1, 3), "addressed to another node")
	require.Error(t, node.RaftStreamOpen(4, 2), "sender not enrolled")
	require.Error(t, node.RaftStreamOpen(2, 2), "sender is the receiver")

	ctx := context.Background()
	fromOne := []*pb.Message{raftSendTestAppend(1)}
	require.ErrorIs(t, node.RaftStream(ctx, 3, 1, fromOne), clusterwire.ErrRaftStreamClosed, "sender not enrolled")
	node.current.Store(&view{Nodes: []Peer{{1, "127.0.0.1:1"}, {2, "127.0.0.1:2"}, {3, "127.0.0.1:3"}}})
	require.ErrorIs(t, node.RaftStream(ctx, 3, 1, fromOne), clusterwire.ErrRaftStreamClosed, "From is not the stream's sender")
	err := node.RaftStream(ctx, 1, 1, fromOne)
	require.ErrorIs(t, err, ErrUnavailable, "an unknown group refuses the frame")
	require.NotErrorIs(t, err, clusterwire.ErrRaftStreamClosed, "and keeps the stream")
	node.current.Store(&view{Nodes: []Peer{{2, "127.0.0.1:2"}}})
	require.ErrorIs(t, node.RaftStream(ctx, 1, 1, fromOne), clusterwire.ErrRaftStreamClosed, "sender removed mid-stream")

	gate := &activationHandler{node: node, transport: &peerTransport{}}
	node.current.Store(&view{Nodes: []Peer{{1, "127.0.0.1:1"}, {2, "127.0.0.1:2"}}})
	require.Error(t, gate.RaftStreamOpen(1, 2), "no stream before the endpoint is published")
	require.ErrorIs(t, gate.RaftStream(ctx, 1, 1, fromOne), ErrUnavailable, "and no frame is stepped")
	gate.transport.ready.Store(true)
	require.NoError(t, gate.RaftStreamOpen(1, 2))
}

// A stream that lived and then ended says nothing against the peer's
// listener: the lane redials for the very next frame. A hold here would drop
// every frame of the lane's groups for its length, one Raft loss report each.
func TestRaftLaneRedialsAtOnceAfterALivedStream(t *testing.T) {
	require.Equal(t, time.Second, raftStreamRedialMax)
	receiver := &raftLanePeer{}
	relay := &raftLaneRelay{}
	node, _, reports := startRaftLaneNode(t, receiver, time.Minute, func(target string) string {
		var err error
		relay.listener, err = net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		relay.target = target
		go relay.serve()
		t.Cleanup(relay.close)
		return relay.listener.Addr().String()
	})
	// Every stream counts as lived from its open, instead of after
	// raftStreamRedialMax of wall clock.
	node.streamLivedAge = time.Nanosecond
	delivered := func(index uint64) bool {
		seen := receiver.seen(1)
		return len(seen) != 0 && seen[len(seen)-1] == index
	}
	require.NoError(t, node.send(1, raftLaneAppend(1, 10)))
	require.Eventually(t, func() bool { return delivered(1) }, 10*time.Second, time.Millisecond)
	relay.cut()
	// The frame after the cut is either written to the dead stream, lost and
	// reported, or finds the stream already gone and opens the next one.
	require.NoError(t, node.send(1, raftLaneAppend(2, 10)))
	require.Eventually(t, func() bool { return delivered(2) || reports.count(1) == 1 }, 10*time.Second, 100*time.Microsecond,
		"the frame after the cut was neither delivered nor reported lost")
	// From the moment the lane knows its stream is gone, nothing is dropped.
	require.NoError(t, node.send(1, raftLaneAppend(3, 10)))
	require.Eventually(t, func() bool { return delivered(3) }, 10*time.Second, time.Millisecond,
		"a frame sent after a lived stream ended was held back: %d loss reports", reports.count(1))
	require.LessOrEqual(t, reports.count(1), 1, "the lane dropped frames while it held its redial")
	require.Equal(t, uint64(2), node.streamsOut[1].Opens.Load())
	require.Eventually(t, func() bool { return node.sendBytes.Load() == 0 }, 10*time.Second, time.Millisecond)
}

// A group's messages travel on lane group % raftDataLanes of their peer, in
// send order, and a snapshot on the peer's snapshot lane and no other.
func TestRaftSendPutsAGroupOnItsLaneAndASnapshotOnItsOwn(t *testing.T) {
	node, _, _ := startRaftLaneNode(t, &raftLanePeer{}, time.Minute, nil)
	// Queues that exist are used as they are: no lane goroutine takes from them.
	var lanes [raftDataLanes + 1]chan packet
	for i := range lanes {
		lanes[i] = make(chan packet, 128)
	}
	node.lanes[2] = lanes
	const groups = 3 * raftDataLanes
	for group := uint64(1); group <= groups; group++ {
		require.NoError(t, node.send(group, raftLaneAppend(group, 10)))
		if group == 5 {
			require.NoError(t, node.send(group, raftSendTestSnapshot(10)))
		}
	}
	for lane := range uint64(raftDataLanes) {
		require.Len(t, lanes[lane], groups/raftDataLanes, "lane %d", lane)
		for range groups / raftDataLanes {
			p := <-lanes[lane]
			require.Equal(t, lane, p.group%raftDataLanes, "group %d traveled on lane %d", p.group, lane)
			require.Equal(t, pb.MsgApp, p.msg.GetType(), "a snapshot traveled on data lane %d", lane)
			require.Equal(t, p.group, p.msg.GetIndex(), "lane %d is out of send order", lane)
		}
	}
	require.Len(t, lanes[raftDataLanes], 1)
	p := <-lanes[raftDataLanes]
	require.Equal(t, pb.MsgSnap, p.msg.GetType())
	require.EqualValues(t, 5, p.group)

	// Lanes that do not exist are started on first use, each with its own stream.
	receiver := &raftLanePeer{}
	node, _, _ = startRaftLaneNode(t, receiver, time.Minute, nil)
	for group := uint64(1); group <= raftDataLanes; group++ {
		require.NoError(t, node.send(group, raftLaneAppend(group, 10)))
	}
	require.Eventually(t, func() bool {
		for group := uint64(1); group <= raftDataLanes; group++ {
			if len(receiver.seen(group)) != 1 {
				return false
			}
		}
		return true
	}, 10*time.Second, time.Millisecond)
	for lane := range node.streamsOut {
		require.Equal(t, uint64(1), node.streamsOut[lane].Frames.Load(), "lane %d", lane)
		require.Equal(t, uint64(1), node.streamsOut[lane].Opens.Load(), "lane %d", lane)
	}
}

// The age check declares a stream dead only once its oldest unacknowledged
// frame is older than the lane's age: a younger frame re-arms the check and
// leaves the stream, its frames and Raft alone.
func TestRaftLaneAgeCheckSparesAYoungerFrame(t *testing.T) {
	lane := &raftSendLane{node: &Node{}, age: time.Hour, moved: make(chan struct{}, 1), losses: make(chan struct{}, 1)}
	lane.aged = time.AfterFunc(time.Hour, func() {})
	t.Cleanup(func() { lane.aged.Stop() })
	stream := &clusterwire.RaftStream{}
	lane.stream = stream
	lane.unacked = []raftSentFrame{{seq: 1, group: 7, charged: 10, at: time.Now()}}
	lane.inflight = 10
	lane.checkAge()
	require.Same(t, stream, lane.stream, "a stream whose oldest frame is younger than the age was declared dead")
	require.Len(t, lane.unacked, 1)
	require.EqualValues(t, 10, lane.inflight)
	require.Empty(t, lane.lost, "no loss was reported")
}
