package clusterraft

import (
	"fmt"
	"math"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	pb "go.etcd.io/raft/v3/raftpb"
)

// journalQuotaReserve is the slice of the quota kept for commands that free
// space. Publishes back off before it is touched.
func journalQuotaReserve(limit int64) int64 {
	return max(int64(64<<20), limit/32)
}

// The quota's lines, lowest first, each a fraction of the reserve R and the
// catch-up budget C below the frame line L - H (H is journalFrameHeadroom).
// Under pressure every class of command is admitted up to its own line, at
// the leader and at every follower, and the lines are ordered so no class can
// take the band the classes above it need:
//
//	pressure  L - H - C - 5R/4  leaders refuse AddsBody commands
//	addsBody  L - H - C - R/2   followers refuse appends that carry an
//	                            AddsBody entry; new snapshot streams are
//	                            staged only on the catch-up budget
//	bounded   L - H - C - R/4   Bounded commands are refused
//	free      L - H - C - R/8   followers refuse every append; leaders
//	                            refuse Free
//	frame     L - H             only maintenance records pass it
//
// So the R/4 between addsBody and bounded is held for dead-letter moves
// whatever publishes do, and the R/8 above it for the acks that free what the
// moves leave behind. The lines compare usage less the catch-up debt, so
// C bytes above them stay for the snapshot streams that replace a stale copy
// of a group, which no line may stop: see admitStream.

// journalCatchupBudget is C, what catch-up snapshot streams may stage and
// reclaim not yet have given back. It must stay above extentBytes/16, the
// least a forced seal frees, so an aborted catch-up stream's debt alone can
// always be paid back by a seal.
func journalCatchupBudget(limit int64) int64 {
	return journalQuotaReserve(limit) / 2
}

// journalPressureReserve is how far below the frame line publishes park: the
// reserve and a quarter of it more, and the catch-up budget.
func journalPressureReserve(limit int64) int64 {
	reserve := journalQuotaReserve(limit)
	return reserve + reserve/4 + journalCatchupBudget(limit)
}

// journalFrameHeadroom is what each stream may need to stage a replacement
// index. It reads only fields that never change after open, so callers need
// not hold q.mu.
func journalFrameHeadroom(q *journalSegmentQuota) int64 {
	return min(int64(maxJournalCheckpointBytes)*max(1, q.streams), q.limit/8)
}

// ErrQuotaPressure is the busy refusal that comes from the journal quota. It
// satisfies errors.Is(err, ErrBusy), so routing and pacing treat it as busy,
// and lets callers tell it from queue-depth or writer-stall busy.
var ErrQuotaPressure = fmt.Errorf("%w: journal quota under pressure", ErrBusy)

// boundedEntryOverhead covers what one admitted entry adds to the journal
// beyond its command: the 16-byte proposal key is charged separately, and
// this is the entry fields, record header and its share of a frame.
const boundedEntryOverhead = 512

// PeerRefusalRoom is the bounded room a voter with this quota reports once its
// usage and charges reach its free line, where it refuses every append. Room
// is zero at the bounded line, an eighth of the reserve below it.
func PeerRefusalRoom(limit int64) int64 { return -journalQuotaReserve(limit) / 8 }

// PeerBoundedSlack is the room a pressured voter keeps below its ceiling
// across every bounded command admitted into its groups. The hooks take it
// off once, before splitting the room among the leader nodes.
const PeerBoundedSlack = 4 << 20

// underPressure counts the charged commands still in flight with the bytes in
// use, so proposals admitted together can't land past the pressure line.
func (q *journalSegmentQuota) underPressure() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.pressuredLocked()
}

func (q *journalSegmentQuota) pressuredLocked() bool {
	return q.extentsHigh || q.lineUsedLocked()+q.bounded+q.inbound+journalFrameHeadroom(q)+journalPressureReserve(q.limit) >= q.limit
}

// lineUsedLocked is the usage every line compares: what is in use less the
// catch-up debt, which the band above the lines holds.
func (q *journalSegmentQuota) lineUsedLocked() int64 {
	return q.used - q.catchupDebt
}

// publishRoom is how many more bytes fit below the pressure line after usage
// and every charged command in flight. It is zero or negative once publishes
// are refused.
func (q *journalSegmentQuota) publishRoom() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	room := q.limit - journalFrameHeadroom(q) - journalPressureReserve(q.limit) - q.lineUsedLocked() - q.bounded - q.inbound
	if q.extentsHigh {
		return min(0, room)
	}
	return room
}

// chargeBelowPressure charges n bytes of in-flight growth if used and
// everything already charged are below the pressure line, and reports whether
// it did. Every proposal admitted below the line is charged until its append
// returns, so what many groups admit at once lands at most one command past
// the line instead of filling the band above it that dead-letter moves need.
func (q *journalSegmentQuota) chargeBelowPressure(n int64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if n < 0 || q.pressuredLocked() {
		return false
	}
	q.bounded += n
	return true
}

// linesTop is where the class lines are measured from: the frame line less
// the catch-up budget.
func linesTop(q *journalSegmentQuota) int64 {
	return q.limit - journalFrameHeadroom(q) - journalCatchupBudget(q.limit)
}

// addsBodyLine is the usage past which followers refuse appends that carry an
// AddsBody entry and new snapshot streams need the catch-up budget.
func addsBodyLine(q *journalSegmentQuota) int64 {
	return linesTop(q) - journalQuotaReserve(q.limit)/2
}

// boundedLine is the usage past which Bounded commands are refused.
func boundedLine(q *journalSegmentQuota) int64 {
	return linesTop(q) - journalQuotaReserve(q.limit)/4
}

// freeLine is the usage past which Free commands are refused, at the leader
// and in followers' appends, so no admitted command reaches the frame line.
func freeLine(q *journalSegmentQuota) int64 {
	return linesTop(q) - journalQuotaReserve(q.limit)/8
}

// classLine is the line a command of class c is admitted up to under
// pressure. AddsBody has none: leaders refuse it at the pressure line.
func classLine(q *journalSegmentQuota, c clusterproposal.Class) int64 {
	if c == clusterproposal.Free {
		return freeLine(q)
	}
	return boundedLine(q)
}

// reserveBounded charges n bytes of in-flight growth if used plus everything
// already charged plus n stays within the bounded line.
func (q *journalSegmentQuota) reserveBounded(n int64) bool {
	return q.reserveClass(clusterproposal.Bounded, n)
}

// reserveClass charges n bytes of in-flight growth if used plus everything
// already charged plus n stays within the line of class c.
func (q *journalSegmentQuota) reserveClass(c clusterproposal.Class, n int64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	granted := n >= 0 && q.lineUsedLocked()+q.bounded+q.inbound+n <= classLine(q, c)
	if q.boundedTrace != nil {
		kind := byte('x')
		if granted {
			kind = 'g'
		}
		q.boundedTrace(kind, q.lineUsedLocked(), q.bounded, n)
	}
	if granted {
		q.bounded += n
	}
	return granted
}

func (q *journalSegmentQuota) releaseBounded(n int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if n < 0 || n > q.bounded {
		panic("invalid bounded journal release")
	}
	q.bounded -= n
	if q.boundedTrace != nil {
		q.boundedTrace('f', q.lineUsedLocked(), q.bounded, n)
	}
}

// pressureRoom reports journal pressure and the bounded room to peer leaders.
// Their debit already charges in-flight peer entries. Leave those entries out
// of the report until written so the same debit is applied only once.
func (q *journalSegmentQuota) pressureRoom() (pressured bool, room int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	used := q.lineUsedLocked() + q.bounded
	pressured = q.extentsHigh || used+journalFrameHeadroom(q)+journalPressureReserve(q.limit) >= q.limit
	return pressured, boundedLine(q) - used
}

func (q *journalSegmentQuota) boundedBytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bounded
}

// maintenanceDue reports whether pressure maintenance should run. The alarm
// raises below the pressure point, so maintenance must cover the whole alarm
// band, and the grace lets a seal, install and certify started by one pass
// finish after usage leaves it.
func (q *journalSegmentQuota) maintenanceDue(now time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	_, clear := journalAlarmThresholds(q.limit, q.streams)
	if q.used >= clear || q.extentsHigh {
		q.maintainUntil = now.Add(pressureEpisodeGrace).UnixNano()
		return true
	}
	return now.UnixNano() < q.maintainUntil
}

// journalAlarmThresholds returns the used-bytes values at which the journal
// usage alarm raises and clears. Both sit below the point where underPressure
// turns true, so clients hear about it before publishers park. They stay
// ordered clear < set < pressure and never go negative on tiny quotas.
func journalAlarmThresholds(limit, streams int64) (set, clear int64) {
	reserve := journalQuotaReserve(limit)
	pressure := max(int64(2), limit-journalFrameHeadroom(&journalSegmentQuota{limit: limit, streams: streams})-journalPressureReserve(limit))
	clear = max(int64(0), pressure-reserve)
	set = min(max(pressure-reserve/2, clear+1), pressure-1)
	return set, clear
}

// A stage is how a snapshot stream's staging is charged: below the addsBody
// line like publish-bearing appends, or on the catch-up budget.
type stageKind int8

const (
	stageRefused stageKind = iota
	stageBelowLine
	stageCatchup
)

// admitStream reserves n bytes, everything a snapshot stream will stage, when
// the stream starts, so streams admitted together can't pass a line between
// them. Staged packs carry message bodies, so a stream that fits below the
// addsBody line with usage and every charge in flight is charged there like
// a publish-bearing append. Past it, a stream that replaces at least as many
// bytes as it stages (held is what the group's state holds on this node) is
// charged to the catch-up budget if it fits there: its install frees what the
// stale state holds, which no line may stand in the way of. A joiner holds
// nothing and waits for the addsBody line. held is called only past the
// line, without q.mu.
func (q *journalSegmentQuota) admitStream(n int64, held func() int64) stageKind {
	if n < 0 {
		return stageRefused
	}
	q.mu.Lock()
	if q.lineUsedLocked()+q.bounded+q.inbound+n <= addsBodyLine(q) {
		q.bounded += n
		q.mu.Unlock()
		return stageBelowLine
	}
	q.mu.Unlock()
	if n > held() {
		return stageRefused
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.catchupDebt+q.catchupReserved+n > journalCatchupBudget(q.limit) {
		return stageRefused
	}
	q.catchupReserved += n
	return stageCatchup
}

// landStage moves n reserved bytes of a stage whose pack was just written:
// below the line the charge ends, since usage now counts them; on the
// catch-up budget they become debt.
func (q *journalSegmentQuota) landStage(kind stageKind, n int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if kind == stageCatchup {
		q.takeCatchupLocked(n)
		q.catchupDebt += n
		return
	}
	q.takeBoundedLocked(n)
}

// releaseStage gives back n reserved bytes a stage did not write.
func (q *journalSegmentQuota) releaseStage(kind stageKind, n int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if kind == stageCatchup {
		q.takeCatchupLocked(n)
		return
	}
	q.takeBoundedLocked(n)
}

func (q *journalSegmentQuota) takeCatchupLocked(n int64) {
	if n < 0 || n > q.catchupReserved {
		panic("invalid catch-up journal release")
	}
	q.catchupReserved -= n
}

func (q *journalSegmentQuota) takeBoundedLocked(n int64) {
	if n < 0 || n > q.bounded {
		panic("invalid bounded journal release")
	}
	q.bounded -= n
}

// groupQuota returns the segment quota this group charges, or nil when the
// journal has none.
func (g *Group) groupQuota() *journalSegmentQuota {
	if g.store == nil || g.store.node == nil {
		return nil
	}
	reader, ok := g.store.node.reader.(*journalSegmentReader)
	if !ok {
		return nil
	}
	return reader.store.quota
}

// admitUnderPressure refuses commands that add bodies once the quota is
// nearly full, here or on another voter of the group, so acks and dead-letter
// moves can still commit. Below the pressure line every command is charged
// its worst-case growth locally. Under pressure a command is charged against
// the line of its class: Bounded ones also against every pressured voter's
// room, Free ones only locally, since followers admit them up to the same
// line. The returned charge is what it reserved locally and the caller must
// hand it to the group or release it. A nil class means AddsBody.
// The classifier runs only under pressure. This must not take g.mu, and
// neither does it.
func (g *Group) admitUnderPressure(command []byte, class func([]byte) clusterproposal.Class) (int64, error) {
	peer, room := false, int64(math.MaxInt64)
	if g.cfg.PeerPressure != nil {
		peer, room = g.cfg.PeerPressure()
	}
	q := g.groupQuota()
	n := int64(len(command)) + int64(len(key{})) + boundedEntryOverhead
	local := false
	if q != nil && !peer {
		if q.chargeBelowPressure(n) {
			return n, nil
		}
		local = true
	} else if q != nil {
		local = q.underPressure()
	}
	if !local && !peer {
		return 0, nil
	}
	c := clusterproposal.AddsBody
	if class != nil {
		c = class(command)
	}
	switch c {
	case clusterproposal.Free:
		if !local {
			return 0, nil
		}
		if !q.reserveClass(c, n) {
			return 0, ErrQuotaPressure
		}
		return n, nil
	case clusterproposal.Bounded:
	default:
		return 0, ErrQuotaPressure
	}
	if peer && room < n {
		return 0, ErrQuotaPressure
	}
	if local && !q.reserveBounded(n) {
		return 0, ErrQuotaPressure
	}
	if g.cfg.PeerDebit != nil && !g.cfg.PeerDebit(n, PeerBoundedSlack) {
		if local {
			q.releaseBounded(n)
		}
		return 0, ErrQuotaPressure
	}
	if local {
		return n, nil
	}
	return 0, nil
}

// releaseBounded gives back a charge from admitUnderPressure.
func (g *Group) releaseBounded(n int64) {
	if n == 0 {
		return
	}
	if q := g.groupQuota(); q != nil {
		q.releaseBounded(n)
	}
}

// admitPeerAppend reports whether an inbound message may be stepped. Only a
// MsgApp that carries entries is refused; heartbeats, empty appends,
// snapshots and responses must always pass so followers keep the leader's
// view of them and can still free space. An append is admitted up to the
// addsBody line, and past it, up to the free line, only if none of its
// entries adds a body. An admitted append is charged its input size until it
// is written, so the appends of many groups admitted at once can't pass a
// line together and run the journal into its hard limit, which would fail
// the shared writer. The caller hands the charge to the group or releases it
// with releaseInbound.
func (g *Group) admitPeerAppend(m *pb.Message, encodedSize uint64) (charge int64, ok bool) {
	if m.GetType() != pb.MsgApp || len(m.GetEntries()) == 0 {
		return 0, true
	}
	q := g.groupQuota()
	if q == nil {
		return 0, true
	}
	n := int64(encodedSize) + int64(len(m.GetEntries()))*journalEntryInputOverhead
	if !q.reservePeerAppend(n, func() bool { return g.appendAddsBody(m.GetEntries()) }) {
		return 0, false
	}
	return n, true
}

// appendAddsBody reports whether any entry of an inbound append adds a body.
// It decodes, so it runs only past the addsBody line.
func (g *Group) appendAddsBody(entries []*pb.Entry) bool {
	for _, e := range entries {
		data := e.GetData()
		if e.GetType() != pb.EntryNormal || len(data) == 0 {
			continue
		}
		if len(data) < len(key{}) || g.class(data[len(key{}):]) == clusterproposal.AddsBody {
			return true
		}
	}
	return false
}

// reservePeerAppend charges n bytes of an inbound append if usage, every
// charge in flight and n stay within the addsBody line, or else within the
// free line when addsBody reports the append adds no body. addsBody is called
// only on the second path, without q.mu.
func (q *journalSegmentQuota) reservePeerAppend(n int64, addsBody func() bool) bool {
	if n < 0 {
		return false
	}
	q.mu.Lock()
	if q.lineUsedLocked()+q.bounded+q.inbound+n <= addsBodyLine(q) {
		q.inbound += n
		q.mu.Unlock()
		return true
	}
	q.mu.Unlock()
	if addsBody() {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.lineUsedLocked()+q.bounded+q.inbound+n > freeLine(q) {
		return false
	}
	q.inbound += n
	return true
}

func (q *journalSegmentQuota) releaseInbound(n int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if n < 0 || n > q.inbound {
		panic("invalid inbound journal release")
	}
	q.inbound -= n
}

func (q *journalSegmentQuota) inboundBytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.inbound
}

// releaseInbound gives back a charge from admitPeerAppend.
func (g *Group) releaseInbound(n int64) {
	if n == 0 {
		return
	}
	if q := g.groupQuota(); q != nil {
		q.releaseInbound(n)
	}
}

// releaseCharges gives back the bounded and inbound charges of one Ready.
func (g *Group) releaseCharges(bounded, inbound int64) {
	g.releaseBounded(bounded)
	g.releaseInbound(inbound)
}
