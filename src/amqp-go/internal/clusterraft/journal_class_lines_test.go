package clusterraft

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"sync/atomic"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// classLines are the quota's lines computed here from their formulas, so no
// assertion reads them from the code under test.
type classLines struct {
	clear, set, pressure, addsBody, bounded, free, frame, reserve, catchup int64
}

// The class lines sit the catch-up budget C = R/2 below where they would
// otherwise be, so the band from the free line to the frame line holds C
// for catch-up snapshot streams on top of the R/8 kept for Free commands.
func expectedClassLines(limit, streams int64) classLines {
	headroom := min(int64(64<<20)*max(1, streams), limit/8)
	reserve := max(int64(64<<20), limit/32)
	catchup := reserve / 2
	frame := limit - headroom
	top := frame - catchup
	set, clear := journalAlarmThresholds(limit, streams)
	return classLines{
		clear: clear, set: set, pressure: top - reserve - reserve/4, addsBody: top - reserve/2,
		bounded: top - reserve/4, free: top - reserve/8, frame: frame, reserve: reserve, catchup: catchup,
	}
}

// quotaOnlyGroup is a group whose only state is its quota: enough for the
// leader's admission and the follower gate.
func quotaOnlyGroup(q *journalSegmentQuota, class func([]byte) clusterproposal.Class) *Group {
	return &Group{class: class, store: &journalGroupStore{node: &journalGroupNode{
		reader: &journalSegmentReader{store: &journalSegmentStorage{quota: q}},
	}}}
}

// appendOf is a follower's inbound append carrying one entry with command.
func appendOf(command []byte) *pb.Message {
	return &pb.Message{Type: pb.MsgApp.Enum(), Entries: []*pb.Entry{{Data: append(make([]byte, len(key{})), command...)}}}
}

func quotaCharged(q *journalSegmentQuota) int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used + q.bounded + q.inbound
}

// classLinesRig drives one in-memory quota through the leader's admission,
// the follower gate and snapshot staging, as the groups of one node do, and
// lands what each grant charged as the journal writer would.
type classLinesRig struct {
	t       *testing.T
	rnd     *rand.Rand
	lines   classLines
	q       *journalSegmentQuota
	g       *Group
	maxCmd  int64
	buf     []byte // zeroed, maxCmd long: a leader's command is a prefix of it
	pending []classLinesCharge
	floor   int64
}

type classLinesCharge struct {
	n       int64
	inbound bool
}

func (r *classLinesRig) size() int64 { return 1 + r.rnd.Int63n(r.maxCmd) }

// leader proposes a command of the given letter and checks the grant against
// its line: below the pressure line everything is charged; past it AddsBody
// is refused and the others go up to their own line.
func (r *classLinesRig) leader(letter byte) {
	s := r.size()
	command := r.buf[:s]
	command[0] = letter
	n := s + int64(len(key{})) + boundedEntryOverhead
	x := quotaCharged(r.q)
	charge, err := r.g.admitUnderPressure(command, letterClass)
	want := x < r.lines.pressure
	switch letter {
	case 'r':
		want = want || x+n <= r.lines.bounded
	case 'a':
		want = want || x+n <= r.lines.free
	}
	require.Equal(r.t, want, err == nil, "leader %c n=%d at x=%d (%+v)", letter, n, x, r.lines)
	if err != nil {
		require.ErrorIs(r.t, err, ErrQuotaPressure)
		return
	}
	require.Equal(r.t, n, charge, "every grant is charged its size")
	if letter == 'p' {
		require.LessOrEqual(r.t, x+n, r.lines.addsBody, "I1: a body landed past the addsBody line")
	}
	r.pending = append(r.pending, classLinesCharge{n: n})
}

// follower steps an inbound append and checks it against the gate: up to the
// addsBody line anything, past it up to the free line only appends with no
// body.
func (r *classLinesRig) follower(letter byte) {
	s := r.size()
	n := s + journalEntryInputOverhead
	x := quotaCharged(r.q)
	charge, ok := r.g.admitPeerAppend(appendOf([]byte{letter}), uint64(s))
	want := x+n <= r.lines.addsBody || letter != 'p' && x+n <= r.lines.free
	require.Equal(r.t, want, ok, "follower %c n=%d at x=%d (%+v)", letter, n, x, r.lines)
	if !ok {
		return
	}
	require.Equal(r.t, n, charge)
	if letter == 'p' {
		require.LessOrEqual(r.t, x+n, r.lines.addsBody, "I1: a body landed past the addsBody line")
	}
	r.pending = append(r.pending, classLinesCharge{n: n, inbound: true})
}

// stage starts a snapshot stream of a group that holds nothing here, which is
// reserved whole below the addsBody line or refused.
func (r *classLinesRig) stage() {
	n := r.size()
	x := quotaCharged(r.q)
	ok := r.q.admitStream(n, func() int64 { return 0 }) == stageBelowLine
	require.Equal(r.t, x+n <= r.lines.addsBody, ok, "stage n=%d at x=%d (%+v)", n, x, r.lines)
	if ok {
		require.LessOrEqual(r.t, x+n, r.lines.addsBody, "I1: a staged pack landed past the addsBody line")
		r.pending = append(r.pending, classLinesCharge{n: n})
	}
}

// land writes one charged command: its charge is released and its bytes
// enter used through the frame reservation, which fails only past the frame
// line.
func (r *classLinesRig) land() {
	if len(r.pending) == 0 {
		return
	}
	i := r.rnd.Intn(len(r.pending))
	c := r.pending[i]
	r.pending[i] = r.pending[len(r.pending)-1]
	r.pending = r.pending[:len(r.pending)-1]
	if c.inbound {
		r.q.releaseInbound(c.n)
	} else {
		r.q.releaseBounded(c.n)
	}
	require.NoError(r.t, r.q.reserveWithHeadroom(c.n, journalFrameHeadroom(r.q)), "I3: an admitted command failed its frame")
}

// reclaim gives back some used bytes, as a punch or a checkpoint does.
func (r *classLinesRig) reclaim() {
	if room := r.q.usedBytes() - r.floor; room > 0 {
		r.q.release(1 + r.rnd.Int63n(min(room, r.lines.reserve/16)))
	}
}

// exitRoom checks I2: whatever bodies did, a quarter of the reserve is free
// below the bounded line.
func (r *classLinesRig) exitRoom() {
	require.True(r.t, r.q.reserveBounded(r.lines.reserve/4), "I2: exit room taken at x=%d (%+v)", quotaCharged(r.q), r.lines)
	r.q.releaseBounded(r.lines.reserve / 4)
}

func (r *classLinesRig) step(ops []func(), weights []int) {
	total := 0
	for _, w := range weights {
		total += w
	}
	pick := r.rnd.Intn(total)
	for i, w := range weights {
		if pick < w {
			ops[i]()
			break
		}
		pick -= w
	}
	require.LessOrEqual(r.t, quotaCharged(r.q), r.lines.free, "I3: usage and charges past the free line")
}

func runClassLines(t *testing.T, limit, streams, seed int64, steps int) {
	lines := expectedClassLines(limit, streams)
	q := &journalSegmentQuota{limit: limit, streams: streams}
	rnd := rand.New(rand.NewSource(seed))
	q.used = lines.pressure - lines.reserve/4 + rnd.Int63n(lines.reserve/4)
	r := &classLinesRig{
		t: t, rnd: rnd, lines: lines, q: q, g: quotaOnlyGroup(q, letterClass),
		maxCmd: lines.reserve / 64, floor: lines.pressure - lines.reserve,
	}
	r.buf = make([]byte, r.maxCmd)

	// Bodies only: leaders' publishes, followers' publish-bearing appends,
	// snapshot packs. The exit room must survive every step.
	bodies := []func(){func() { r.leader('p') }, func() { r.follower('p') }, r.stage, r.land, r.reclaim}
	maxX := int64(0)
	for range steps {
		r.step(bodies, []int{15, 40, 15, 28, 2})
		r.exitRoom()
		maxX = max(maxX, quotaCharged(q))
	}
	require.Greater(t, maxX, lines.addsBody-lines.reserve/8, "the bodies never came near the addsBody line")

	// Every class.
	all := []func(){
		func() { r.leader('p') }, func() { r.leader('r') }, func() { r.leader('a') },
		func() { r.follower('p') }, func() { r.follower('r') }, func() { r.follower('a') },
		r.stage, r.land, r.reclaim,
	}
	for range steps {
		r.step(all, []int{10, 15, 15, 15, 10, 10, 5, 18, 2})
	}
	for len(r.pending) > 0 {
		r.land()
	}
	require.LessOrEqual(t, q.usedBytes(), lines.free)
}

// The quota's lines and gates, over random interleavings of every class at
// every gate, for limits 1 to 8 GiB and one or two streams:
// I1 no body is granted past the addsBody line; I2 after bodies alone a
// quarter of the reserve is free under the bounded line; I3 usage and charges
// stay within the free line, so no admitted command fails its frame; I4 the
// lines are ordered. Every gate also grants exactly what its line allows.
func TestQuotaClassLinesProperty(t *testing.T) {
	const seeds, steps = int64(6), 800
	for limit := int64(1 << 30); limit <= 8<<30; limit *= 2 {
		for streams := int64(1); streams <= 2; streams++ {
			t.Run(fmt.Sprintf("%dGiB-%dstream", limit>>30, streams), func(t *testing.T) {
				q := &journalSegmentQuota{limit: limit, streams: streams}
				set, clear := journalAlarmThresholds(limit, streams)
				pressure := limit - journalFrameHeadroom(q) - journalPressureReserve(limit)
				ordered := []int64{clear, set, pressure, addsBodyLine(q), boundedLine(q), freeLine(q), limit - journalFrameHeadroom(q), limit}
				for i := 1; i < len(ordered); i++ {
					require.Less(t, ordered[i-1], ordered[i], "I4: clear < set < pressure < addsBody < bounded < free < frame < limit: %v", ordered)
				}
				lines := expectedClassLines(limit, streams)
				require.Equal(t, []int64{lines.addsBody, lines.bounded, lines.free}, ordered[3:6])
				for seed := int64(1); seed <= seeds; seed++ {
					runClassLines(t, limit, streams, seed, steps)
				}
			})
		}
	}
}

// The classifier decodes, so it must not run on the hot path: not for a
// leader's proposal below the pressure line, not for a follower's append
// below the addsBody line.
func TestJournalClassifierRunsOnlyPastItsLine(t *testing.T) {
	lines := expectedClassLines(1<<30, 1)
	q := &journalSegmentQuota{limit: 1 << 30, streams: 1}
	var calls atomic.Int64
	g := quotaOnlyGroup(q, func(data []byte) clusterproposal.Class {
		calls.Add(1)
		return letterClass(data)
	})
	const n = 200
	q.used = lines.pressure - 2*n*(4<<10)
	for i := range n {
		command := []byte{"pra"[i%3], 0, 0, 0}
		charge, err := g.admitUnderPressure(command, g.class)
		require.NoError(t, err)
		g.releaseBounded(charge)
	}
	require.Zero(t, calls.Load(), "a leader below the pressure line classifies nothing")

	q.used = lines.addsBody - 2*n*(4<<10)
	require.True(t, q.underPressure(), "past the pressure line, as followers usually are when it matters")
	for i := range n {
		charge, ok := g.admitPeerAppend(appendOf([]byte{"pra"[i%3]}), 4<<10)
		require.True(t, ok)
		g.releaseInbound(charge)
	}
	require.Zero(t, calls.Load(), "a follower below the addsBody line classifies nothing")

	q.used = lines.addsBody
	_, ok := g.admitPeerAppend(appendOf([]byte{'a'}), 4<<10)
	require.True(t, ok)
	require.EqualValues(t, 1, calls.Load(), "past it the append is classified")
}

// borrowedExit is a valid borrowed dead-letter envelope for queue whose
// header carries props bytes of properties, so its kind 26 is about that size.
func borrowedExit(t *testing.T, queue string, props int) []byte {
	t.Helper()
	header := binary.BigEndian.AppendUint32([]byte{0, 0, 0}, uint32(props))
	header = append(header, make([]byte, props)...)
	env, err := clusterpayload.AppendBorrowedEnvelope(nil, header, clusterpayload.BorrowRef{
		Custodian: 1, DeadLetter: 1, Skip: 7, StoredSize: 64, StoredKind: clusterpayload.RawEnvelope, Queue: queue,
	}, 1<<20)
	require.NoError(t, err)
	return env
}

// Every voter of a group at the addsBody line, filled by publishes: a
// dead-letter exit (kind 26, Bounded like the ref move, kind 25) is admitted
// by the leader, admitted by both followers and lands on all three. Moves go on until the leader's bounded line, and
// there an ack still passes everywhere.
func TestExitAdmittedWithEveryVoterAtAddsBodyLine(t *testing.T) {
	const limit = int64(1 << 30)
	lines := expectedClassLines(limit, 1)
	qs := make([]*journalSegmentQuota, 3)
	nodes := make([]*Group, 3)
	for i := range nodes {
		qs[i] = &journalSegmentQuota{limit: limit, streams: 1}
		nodes[i] = quotaOnlyGroup(qs[i], clusterqueue.JournalClass)
	}
	leader, followers := nodes[0], nodes[1:]
	// The leader's view of its followers, as the peer table reports it.
	peerRoom := func() (bool, int64) {
		pressured, room := false, int64(math.MaxInt64)
		for _, f := range followers {
			if p, r := f.groupQuota().pressureRoom(); p {
				pressured, room = true, min(room, r-PeerBoundedSlack)
			}
		}
		return pressured, room
	}
	leader.cfg.PeerPressure = peerRoom
	leader.cfg.PeerDebit = func(n, _ int64) bool { _, room := peerRoom(); return room >= n }

	publish, err := clusterqueue.EncodePublishBatch("src", 1, [][]byte{make([]byte, 30<<10), make([]byte, 30<<10)})
	require.NoError(t, err)
	require.Equal(t, clusterproposal.AddsBody, clusterqueue.JournalClass(publish))
	// Publishes from the groups each node follows, largest first, until
	// each gate refuses: every node ends within a small append of the line.
	for i, g := range nodes {
		for _, size := range []uint64{1 << 20, 64 << 10, 1 << 10, 1} {
			for {
				charge, ok := g.admitPeerAppend(appendOf(publish), size)
				if !ok {
					break
				}
				g.releaseInbound(charge)
				require.NoError(t, qs[i].reserve(charge))
			}
		}
		require.Greater(t, qs[i].usedBytes(), lines.addsBody-(1<<10), "node %d", i)
		require.LessOrEqual(t, qs[i].usedBytes(), lines.addsBody, "node %d", i)
	}
	_, err = leader.admitUnderPressure(publish, clusterqueue.JournalClass)
	require.ErrorIs(t, err, ErrQuotaPressure, "the leader refuses publishes")

	move, err := clusterqueue.EncodeBorrowedDeadLetters("dlq", 1, [][]byte{borrowedExit(t, "dlq", 4<<10)})
	require.NoError(t, err)
	require.Equal(t, clusterproposal.Bounded, clusterqueue.JournalClass(move))
	commit := func(command []byte) error {
		charge, err := leader.admitUnderPressure(command, clusterqueue.JournalClass)
		if err != nil {
			return err
		}
		leader.releaseBounded(charge)
		require.NoError(t, qs[0].reserveWithHeadroom(charge, journalFrameHeadroom(qs[0])))
		for i, f := range followers {
			inbound, ok := f.admitPeerAppend(appendOf(command), uint64(charge))
			require.True(t, ok, "follower %d refused an admitted entry", i+1)
			f.releaseInbound(inbound)
			require.NoError(t, qs[i+1].reserveWithHeadroom(inbound, journalFrameHeadroom(qs[i+1])))
		}
		return nil
	}
	moves := 0
	for ; ; moves++ {
		if err := commit(move); err != nil {
			require.ErrorIs(t, err, ErrQuotaPressure)
			break
		}
	}
	n := int64(len(move)) + int64(len(key{})) + boundedEntryOverhead
	require.GreaterOrEqual(t, int64(moves), (lines.reserve/4-PeerBoundedSlack-2*journalEntryInputOverhead)/(n+journalEntryInputOverhead),
		"the band above the addsBody line holds a quarter reserve of moves")
	for i, q := range qs {
		require.LessOrEqual(t, q.usedBytes(), lines.bounded+journalEntryInputOverhead, "node %d past the bounded line", i)
	}

	ack, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.AckMessage, Queue: "dlq", Sequence: 1})
	require.NoError(t, err)
	require.Equal(t, clusterproposal.Free, clusterqueue.JournalClass(ack))
	require.NoError(t, commit(ack), "an ack passes at the bounded line")
}
