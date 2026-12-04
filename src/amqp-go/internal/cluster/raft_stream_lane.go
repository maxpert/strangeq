package cluster

import (
	"context"
	"errors"
	mathrand "math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterwire"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	// raftStreamWindow is the frame bytes a data lane keeps unacknowledged.
	// A frame larger than the window travels alone.
	raftStreamWindow = 4 << 20
	// raftStreamUnackedAge is how long a frame may stay unacknowledged, and
	// how long a write may take, before the lane declares its stream dead. A
	// one-way stream has no reply to time out on; a partitioned peer would
	// otherwise only fill the socket buffer.
	raftStreamUnackedAge = 1500 * time.Millisecond
	// raftStreamIdle closes a stream that carried nothing for this long.
	raftStreamIdle      = 30 * time.Second
	raftStreamRedialMin = 50 * time.Millisecond
	raftStreamRedialMax = time.Second
)

// raftSentFrame is a frame the peer has not acknowledged. base is this node's
// debit total to the peer read before the frame was written: the pressure
// status of an ACK whose cursor ends at this frame was produced after the
// peer consumed it, so that status is never older than base.
type raftSentFrame struct {
	seq, group    uint64
	charged, base int64
	at            time.Time
}

// raftSendLane is one data lane to one peer: a single writer on a single
// stream, so a group's messages arrive in the order they were sent. Nothing
// is resent or resumed here: a frame the peer refuses, and every frame on a
// stream that dies, is lost, and the lane tells Raft which group lost one.
// That report repairs a leader's appends (the follower is probed again from
// its match). Any other message lost with them, an append's answer, a vote, a
// leadership hand-over, has no report that brings it back: Raft's own
// heartbeat and election timers cover it, which is why the peer handles such
// a frame even behind a refusal instead of discarding it.
type raftSendLane struct {
	node     *Node
	peer     uint64
	id       uint8
	counters *clusterwire.RaftStreamCounters
	// moved is poked when the window opens or the stream is lost.
	moved chan struct{}
	aged  *time.Timer
	age   time.Duration
	// lived is the age at which an ended stream counts as lived (lose).
	lived time.Duration

	// mu guards the fields below. It is never held across a write, a dial
	// or a report to Raft.
	mu         sync.Mutex
	stream     *clusterwire.RaftStream
	opened     time.Time
	generation uint32 // of the last dial; see clusterwire.NextRaftStreamGeneration
	seq        uint64
	epoch      uint32 // NACKs read on this stream
	unacked    []raftSentFrame
	inflight   int64
	redialAt   time.Time
	backoff    time.Duration

	// lost holds the groups Raft has yet to hear lost a frame. The ACK
	// reader and the writer only add to it, so a group that is slow to take
	// its report never holds up the lane's sends. The reports themselves go
	// out one at a time, each bounded by a second, and one that Raft does not
	// take in that time is dropped: the group then learns of the loss from
	// its next reject or heartbeat, as it would without any report.
	lostMu sync.Mutex
	lost   []uint64
	losses chan struct{}
}

func (n *Node) sendLoop(peer uint64, id uint8, queue <-chan packet) {
	defer n.wg.Done()
	lane := &raftSendLane{node: n, peer: peer, id: id, counters: &n.streamsOut[id], moved: make(chan struct{}, 1),
		losses: make(chan struct{}, 1), age: raftStreamUnackedAge, lived: raftStreamRedialMax}
	if n.streamUnackedAge != 0 {
		lane.age = n.streamUnackedAge
	}
	if n.streamLivedAge != 0 {
		lane.lived = n.streamLivedAge
	}
	lane.aged = time.AfterFunc(time.Hour, lane.checkAge)
	lane.aged.Stop()
	n.wg.Add(1)
	go lane.reportLosses()
	idle := time.NewTimer(raftStreamIdle)
	var ahead packet
	defer func() {
		idle.Stop()
		lane.aged.Stop()
		lane.lose(lane.current(), false)
		n.discardRaftSendQueue(queue, ahead)
	}()
	var slot [16]*pb.Message
	for {
		p := ahead
		ahead = packet{}
		if p.msg == nil {
			select {
			case <-n.ctx.Done():
				return
			case <-idle.C:
				lane.closeIdle()
				idle.Reset(raftStreamIdle)
				continue
			case p = <-queue:
			}
		}
		slot[0] = p.msg
		var messages []*pb.Message
		var charged int64
		messages, charged, ahead = gatherRaftSendBatch(queue, p.group, slot[:1], p.bytes)
		lane.send(p.group, messages, charged)
		clear(slot[:])
		idle.Reset(raftStreamIdle)
	}
}

func (l *raftSendLane) current() *clusterwire.RaftStream {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stream
}

// send writes one batch as one frame, or drops it and tells Raft.
func (l *raftSendLane) send(group uint64, messages []*pb.Message, charged int64) {
	n := l.node
	drop := func() {
		n.sendBytes.Add(-charged)
		l.report(group)
	}
	stream := l.connect()
	if stream == nil {
		drop()
		return
	}
	l.mu.Lock()
	for l.stream == stream && l.inflight != 0 && l.inflight+charged > raftStreamWindow {
		l.mu.Unlock()
		select {
		case <-l.moved:
		case <-n.ctx.Done():
			n.sendBytes.Add(-charged)
			return
		}
		l.mu.Lock()
	}
	if l.stream != stream {
		l.mu.Unlock()
		drop()
		return
	}
	now := time.Now()
	seq, epoch := l.seq, l.epoch
	l.seq++
	l.unacked = append(l.unacked, raftSentFrame{seq: seq, group: group, charged: charged,
		base: n.pressure.peer(l.peer).debited.Load(), at: now})
	l.inflight += charged
	if len(l.unacked) == 1 {
		l.aged.Reset(l.age)
	}
	l.mu.Unlock()
	err := stream.Send(seq, epoch, group, messages, now.Add(l.age))
	switch {
	case err == nil:
	case errors.Is(err, clusterwire.ErrUnsent) && l.unsend(stream, seq):
		drop()
	default:
		l.lose(stream, true)
	}
}

// unsend takes back the newest frame, of which nothing was written.
func (l *raftSendLane) unsend(stream *clusterwire.RaftStream, seq uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	last := len(l.unacked) - 1
	if l.stream != stream || last < 0 || l.unacked[last].seq != seq {
		return false
	}
	l.inflight -= l.unacked[last].charged
	l.unacked = l.unacked[:last]
	l.seq = seq
	return true
}

// connect returns the lane's stream, opening one unless a failed stream or
// dial is still backing off.
func (l *raftSendLane) connect() *clusterwire.RaftStream {
	n := l.node
	l.mu.Lock()
	stream, wait := l.stream, time.Until(l.redialAt)
	if stream == nil && wait <= 0 {
		l.generation = clusterwire.NextRaftStreamGeneration(l.generation)
	}
	generation := l.generation
	l.mu.Unlock()
	if stream != nil {
		return stream
	}
	client, target := n.peerClient(), address(n.view(), l.peer)
	if wait > 0 || client == nil || target == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(n.ctx, l.age)
	stream, err := client.OpenRaftStream(ctx, target, n.cfg.Peer.ID, l.peer, l.id, generation, l.counters)
	cancel()
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.backOff()
		return nil
	}
	l.stream, l.opened, l.seq, l.epoch = stream, time.Now(), 0, 0
	n.wg.Add(1)
	go l.readAcks(stream)
	return stream
}

// backOff runs under mu.
func (l *raftSendLane) backOff() {
	l.backoff = min(max(2*l.backoff, raftStreamRedialMin), raftStreamRedialMax)
	l.redialAt = time.Now().Add(l.backoff/2 + mathrand.N(l.backoff/2+1)) //nolint:gosec // G404: redial jitter, not a secret
}

func (l *raftSendLane) readAcks(stream *clusterwire.RaftStream) {
	defer l.node.wg.Done()
	for {
		ack, err := stream.ReadAck()
		if err != nil || !l.acknowledge(stream, ack) {
			l.lose(stream, true)
			return
		}
	}
}

// acknowledge releases the frames below the ACK's cursor. It reports false
// for an ACK the stream could not have earned.
func (l *raftSendLane) acknowledge(stream *clusterwire.RaftStream, ack clusterwire.RaftStreamAck) bool {
	n := l.node
	l.mu.Lock()
	if l.stream != stream {
		l.mu.Unlock()
		return true
	}
	if ack.Cursor > l.seq {
		l.mu.Unlock()
		return false
	}
	var released, base int64
	var refused uint64
	done := 0
	for ; done < len(l.unacked) && l.unacked[done].seq < ack.Cursor; done++ {
		frame := l.unacked[done]
		released += frame.charged
		base = frame.base
		if ack.Nack && frame.seq == ack.NackSeq {
			refused = frame.group
		}
	}
	l.unacked = append(l.unacked[:0], l.unacked[done:]...)
	l.inflight -= released
	if ack.Nack {
		// Frames written from here on tell the peer this NACK was read.
		l.epoch++
	}
	if len(l.unacked) == 0 {
		l.aged.Stop()
	} else {
		l.aged.Reset(time.Until(l.unacked[0].at.Add(l.age)))
	}
	l.mu.Unlock()
	n.sendBytes.Add(-released)
	l.poke()
	if done != 0 {
		if status, ok := decodePressureStatus(ack.Status()); ok {
			n.pressure.peer(l.peer).record(status, base, time.Now())
		}
	}
	if refused != 0 {
		// The peer skips the refused group's frames until one says its
		// NACK was read; the lane's other groups lost nothing.
		l.report(refused)
	}
	return true
}

func (l *raftSendLane) poke() {
	select {
	case l.moved <- struct{}{}:
	default:
	}
}

func (l *raftSendLane) checkAge() {
	l.mu.Lock()
	stream := l.stream
	expired := false
	if stream != nil && len(l.unacked) != 0 {
		if left := time.Until(l.unacked[0].at.Add(l.age)); left > 0 {
			l.aged.Reset(left)
		} else {
			expired = true
		}
	}
	l.mu.Unlock()
	if expired {
		l.lose(stream, true)
	}
}

func (l *raftSendLane) closeIdle() {
	l.mu.Lock()
	stream := l.stream
	if stream == nil || len(l.unacked) != 0 {
		l.mu.Unlock()
		return
	}
	l.stream = nil
	l.mu.Unlock()
	stream.Close()
}

// lose ends the stream if it is still the lane's. Every unacknowledged frame
// is lost with it, so each group that had one hears of it once. The next
// frame redials at once when the stream had lived: its end says nothing
// against the peer's listener, and a hold would drop every frame of the
// lane's groups meanwhile. Only a stream that died young backs off like a
// failed dial, so a peer that accepts and closes is not dialed in a loop.
func (l *raftSendLane) lose(stream *clusterwire.RaftStream, report bool) {
	if stream == nil {
		return
	}
	n := l.node
	l.mu.Lock()
	if l.stream != stream {
		l.mu.Unlock()
		return
	}
	l.stream = nil
	var groups []uint64
	for _, frame := range l.unacked {
		if !slices.Contains(groups, frame.group) {
			groups = append(groups, frame.group)
		}
	}
	released := l.inflight
	l.unacked, l.inflight = l.unacked[:0], 0
	l.aged.Stop()
	if time.Since(l.opened) < l.lived {
		l.backOff()
	} else {
		l.backoff, l.redialAt = 0, time.Time{}
	}
	l.mu.Unlock()
	stream.Close()
	n.sendBytes.Add(-released)
	l.poke()
	if report {
		l.report(groups...)
	}
}

// report queues groups for reportLosses. A group already waiting is told
// once: its report has not been made, so it covers the newer loss too.
func (l *raftSendLane) report(groups ...uint64) {
	l.lostMu.Lock()
	for _, group := range groups {
		if !slices.Contains(l.lost, group) {
			l.lost = append(l.lost, group)
		}
	}
	l.lostMu.Unlock()
	select {
	case l.losses <- struct{}{}:
	default:
	}
}

func (l *raftSendLane) reportLosses() {
	n := l.node
	defer n.wg.Done()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-l.losses:
		}
		for {
			l.lostMu.Lock()
			if len(l.lost) == 0 {
				l.lostMu.Unlock()
				break
			}
			group := l.lost[0]
			l.lost = append(l.lost[:0], l.lost[1:]...)
			l.lostMu.Unlock()
			n.reportSend(group, l.peer, false, false)
		}
	}
}
