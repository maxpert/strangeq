package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
)

// A seeded model of one client over the real frame processor and delivery
// loop, with a real queue machine behind a fake runtime that adds commit
// latency, held replies and one injectable session failure.
//
// Invariants (a failure names the one it broke):
//
//	I1  a message acked without a 406 is never delivered again, except an ack
//	    that never committed because its session was failed on purpose
//	I2  a 406 arrives exactly where the model says the tag is unknown
//	I3  at quiescence ready + unacked = published - acked - dropped
//	I4  client-visible unacked per consumer never exceeds its prefetch
//	I5  a session's sequence goes up by exactly 1 per new command
//	I6  no connection-level error, and no channel error but the expected 406
//	I7  a held commit never stops the frame processor (a later frame is still
//	    answered while the commit is held)
//	I8  a parked readiness wait is canceled once a settlement is queued; the
//	    wait ends on nothing else, so a lost wake leaves the settlement queued
//	    behind the parked wait, and a quiescence or final drain that never
//	    comes names I8
//
// In window mode the runtime accepts commands in order, as a leader does, so a
// session may keep several in flight. Each command
// is applied as it is accepted and its reply comes later, and now and then a
// leader loss drops the replies of the commands in flight and the log tail
// behind the first of them. I1-I6 then also hold for commands that were
// replayed, and I5 allows a replay of a sequence already applied.
//
// I7 and I8 are liveness invariants: mutating the queue into a synchronous commit, or
// pushing without a wake, breaks no safety property, it only stops things from
// moving.
//
// The client can only name tags it has seen, so the operations that touch every
// outstanding tag (multiple=true with tag 0, basic.recover) first fill the
// consumer's window: at that point the server can hold no tag the client has
// not seen. Every settlement may also cover ghosts, the deliveries of a
// consumer the server ended (its session failed): the server already requeued
// them, so it ignores and counts their settlement. A client basic.cancel ends
// no delivery: as in RabbitMQ 4.4, the channel keeps the cancelled consumer's
// unacked deliveries, they settle as usual, and the channel's close or
// basic.recover requeues them. SETTLE_PROPERTY_SEED shifts the seeds.

const propQueue = "jobs"

// propRuntime runs the real queue machine and records what the invariants
// need: commit order per session, which attempts committed, and the sessions
// failed on purpose.
type propRuntime struct {
	state   localClusterMachine
	applies bool
	window  bool
	b       *ClusterBroker
	hold    atomic.Pointer[holdGate] // set while the model holds commits
	logMu   sync.Mutex               // window mode: the leader's log, applied in the order accepted

	proposed  atomic.Int32 // window mode: commands accepted and not yet answered
	gated     atomic.Int32 // window mode: accepted commands whose reply the hold gate holds
	maxWindow atomic.Int32
	lossLeft  int // window mode: commands the current leader loss still affects
	lossFate  orderedFate
	losses    int
	gaps      int
	// gapHold, set by armGap, makes the next session command accepted in
	// order a forced leader loss: the log drops it and its reply waits for
	// gapHold to close, so the session's next command is refused for the gap.
	// forcing, set by pauseLosses, starts no other loss meanwhile, or it could
	// drop that next command too.
	gapHold  chan struct{}
	gapTaken bool
	forcing  bool

	mu         sync.Mutex
	rng        *rand.Rand
	lastSeq    map[clusterqueue.SessionID]uint64
	committed  map[clusterqueue.AttemptID]bool
	failed     map[clusterqueue.SessionID]bool
	armed      bool
	fired      int
	violations []string
}

func newPropRuntime(seed int64, applies bool) *propRuntime {
	return &propRuntime{applies: applies, rng: rand.New(rand.NewSource(seed)),
		lastSeq: map[clusterqueue.SessionID]uint64{}, committed: map[clusterqueue.AttemptID]bool{},
		failed: map[clusterqueue.SessionID]bool{}}
}

func (r *propRuntime) AppliesAckAndClaim() bool { return r.applies }

func (r *propRuntime) violate(format string, args ...any) {
	r.mu.Lock()
	r.violations = append(r.violations, fmt.Sprintf(format, args...))
	r.mu.Unlock()
}

func (r *propRuntime) gate() *holdGate { return r.hold.Load() }

func (r *propRuntime) setGate(g *holdGate) { r.hold.Store(g) }

func (r *propRuntime) arm() {
	r.mu.Lock()
	r.armed = true
	r.mu.Unlock()
}

func (r *propRuntime) disarm() {
	r.mu.Lock()
	r.armed = false
	r.mu.Unlock()
}

// fireLocked counts the armed failure as fired on session, whose settlement
// will not commit. The caller holds r.mu.
func (r *propRuntime) fireLocked(session clusterqueue.SessionID) {
	r.fired++
	r.failed[session] = true
}

func (r *propRuntime) firedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fired
}

// lost reports whether an acked or dropped message may legitimately come back:
// its settlement never committed and its session was failed on purpose.
func (r *propRuntime) lost(m *pmsg) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !m.resolved {
		return r.fired > 0
	}
	return !r.committed[m.attempt] && r.failed[m.session]
}

func (r *propRuntime) takeViolation() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.violations) == 0 {
		return ""
	}
	v := r.violations[0]
	r.violations = r.violations[1:]
	return v
}

func (r *propRuntime) Submit(ctx context.Context, queue string, request []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(request)
	if err != nil {
		return r.state.Submit(ctx, queue, request)
	}
	session := isSettleOrClaim(command.Kind) || command.Kind == clusterqueue.RequeueMessage
	if g := r.gate(); g != nil && isSettleOrClaim(command.Kind) {
		g.wait()
	}
	if r.window && command.Sequence != 0 {
		latency, heldReply := r.delays(session)
		time.Sleep(latency)
		r.logMu.Lock()
		data, err := r.applyLogged(ctx, queue, request, &command, false)
		r.logMu.Unlock()
		time.Sleep(heldReply)
		return data, err
	}
	r.mu.Lock()
	if command.Sequence != 0 {
		if want := r.lastSeq[command.Session] + 1; command.Sequence != want {
			r.violations = append(r.violations, fmt.Sprintf("I5: session %d got sequence %d after %d (kind %d)",
				command.Session, command.Sequence, want-1, command.Kind))
		}
		r.lastSeq[command.Session] = command.Sequence
	}
	if r.armed && r.corruptLocked(&command) {
		r.armed = false
		r.fireLocked(command.Session)
		if request, err = clusterqueue.EncodeCommand(command); err != nil {
			r.mu.Unlock()
			return nil, err
		}
	}
	var latency, heldReply time.Duration
	if session {
		latency = time.Duration(r.rng.Intn(300)) * time.Microsecond
		if r.rng.Intn(40) == 0 {
			heldReply = time.Duration(1+r.rng.Intn(3)) * time.Millisecond
		}
	}
	r.mu.Unlock()

	time.Sleep(latency)
	data, err := r.state.Submit(ctx, queue, request)
	if err == nil {
		r.record(command, data)
	}
	time.Sleep(heldReply)
	return data, err
}

// delays draws how long a session command takes to commit and, rarely, to be
// answered.
func (r *propRuntime) delays(session bool) (latency, heldReply time.Duration) {
	if !session {
		return 0, 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	latency = time.Duration(r.rng.Intn(300)) * time.Microsecond
	if r.rng.Intn(40) == 0 {
		heldReply = time.Duration(1+r.rng.Intn(3)) * time.Millisecond
	}
	return latency, heldReply
}

// applyLogged applies one session command and checks I5 on its outcome: a
// command either applies as the next sequence, repeats one already applied, or
// is refused for a gap and changes nothing. replyLost says the session will
// never see the reply. The caller holds r.logMu.
//
// An armed failure damages the command, and fires only once the outcome shows
// the session will learn of the damage, so a failure counted as fired always
// ends the session.
func (r *propRuntime) applyLogged(ctx context.Context, queue string, request []byte, command *clusterqueue.QueueCommand, replyLost bool) ([]byte, error) {
	r.mu.Lock()
	request, damaged, err := r.damageLocked(request, command)
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	data, err := r.state.Submit(ctx, queue, request)
	if err != nil {
		r.settleDamage(damaged, command.Session, false)
		return data, err
	}
	resp, derr := clusterqueue.DecodeResponse(data)
	refused := resp.Err()
	if derr == nil && unappliedRefusal(refused) {
		// The machine changed nothing, so the damage lands only if the
		// session hears the refusal. It never hears a lost reply, and it
		// meets a gap by sending the intact command again. A damaged replay
		// of a sequence already applied is answered with a conflict: heard,
		// it ends the session; lost, the next intact replay is answered from
		// the recorded outcome.
		gap := errors.Is(refused, clusterqueue.ErrSequenceGap)
		r.settleDamage(damaged, command.Session, !replyLost && !gap)
		if gap {
			r.mu.Lock()
			r.gaps++
			r.mu.Unlock()
		}
		return data, nil
	}
	// Applied, the damage is in the machine: a replay of the intact command
	// is answered with a conflict, so the session learns of it even when this
	// reply is lost.
	r.settleDamage(damaged, command.Session, true)
	r.record(*command, data)
	if derr != nil {
		return data, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch last := r.lastSeq[command.Session]; {
	case command.Sequence == last+1:
		r.lastSeq[command.Session] = command.Sequence
	case command.Sequence > last+1:
		r.violations = append(r.violations, fmt.Sprintf("I5: session %d applied sequence %d after %d (kind %d)",
			command.Session, command.Sequence, last, command.Kind))
	}
	return data, nil
}

// damageLocked damages command with the armed failure, if it can, and returns
// the request to submit. The caller holds r.mu.
func (r *propRuntime) damageLocked(request []byte, command *clusterqueue.QueueCommand) (submit []byte, damaged bool, err error) {
	if !r.armed || !r.corruptLocked(command) {
		return request, false, nil
	}
	r.armed = false
	submit, err = clusterqueue.EncodeCommand(*command)
	return submit, true, err
}

// settleDamage decides the armed failure once a damaged command has its
// outcome: it fires on session if the damage lands, and is armed again for a
// later command if not.
func (r *propRuntime) settleDamage(damaged bool, session clusterqueue.SessionID, lands bool) {
	if !damaged {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if lands {
		r.fireLocked(session)
	} else {
		r.armed = true
	}
}

// unappliedRefusal reports whether err refuses a session command that the
// machine did not apply.
func unappliedRefusal(err error) bool {
	for _, refusal := range []error{clusterqueue.ErrSequenceGap, clusterqueue.ErrStaleSequence, clusterqueue.ErrSequenceConflict,
		clusterqueue.ErrUnknownSession, clusterqueue.ErrSessionClosed, clusterqueue.ErrSessionOwner} {
		if errors.Is(err, refusal) {
			return true
		}
	}
	return false
}

// SubmitOrdered is a leader accepting a command into its log: the command is
// applied now, in call order, and the reply comes from wait. During a leader
// loss, the replies of the commands in flight are lost and the log drops the
// next one to three commands, so a later one is refused for a gap.
func (r *propRuntime) SubmitOrdered(ctx context.Context, queue string, request []byte) (func(context.Context) ([]byte, error), error) {
	command, err := clusterqueue.DecodeCommand(request)
	if err != nil || !r.window || command.Sequence == 0 {
		data, err := r.state.Submit(ctx, queue, request)
		return func(context.Context) ([]byte, error) { return data, err }, nil
	}
	session := isSettleOrClaim(command.Kind) || command.Kind == clusterqueue.RequeueMessage
	latency, heldReply := r.delays(session)
	latency *= 4 // replies trail the log, so a session finds several commands in flight
	r.logMu.Lock()
	r.mu.Lock()
	fate := fateApply
	var held chan struct{}
	switch {
	case r.gapHold != nil && session:
		fate, held = fateDrop, r.gapHold
		r.gapHold, r.gapTaken = nil, true
		r.losses++
	case r.forcing:
	default:
		if r.lossLeft == 0 && r.rng.Intn(25) == 0 {
			r.lossLeft, r.lossFate = 1+r.rng.Intn(3), []orderedFate{fateLoseReply, fateDrop}[r.rng.Intn(2)]
			r.losses++
		}
		if r.lossLeft > 0 {
			fate = r.lossFate
			r.lossLeft--
		}
	}
	lostReply := time.Duration(1+r.rng.Intn(3)) * time.Millisecond
	r.mu.Unlock()
	var data []byte
	if fate != fateDrop {
		data, err = r.applyLogged(ctx, queue, request, &command, fate == fateLoseReply)
	}
	r.logMu.Unlock()
	n := r.proposed.Add(1)
	for {
		m := r.maxWindow.Load()
		if n <= m || r.maxWindow.CompareAndSwap(m, n) {
			break
		}
	}
	return func(ctx context.Context) ([]byte, error) {
		defer r.proposed.Add(-1)
		time.Sleep(latency)
		if g := r.gate(); g != nil && isSettleOrClaim(command.Kind) {
			r.gated.Add(1)
			g.wait()
			r.gated.Add(-1)
		}
		time.Sleep(heldReply)
		if held != nil {
			select {
			case <-held:
			case <-ctx.Done():
			}
		}
		if fate != fateApply {
			// A lost leader is noticed late, and sessions keep sending until then.
			time.Sleep(lostReply)
			return nil, cluster.ErrUncertain
		}
		return data, err
	}, nil
}

// corruptLocked swaps one attempt of a queued-settlement command for one the
// machine doesn't know, so the machine settles the prefix and refuses the rest.
func (r *propRuntime) corruptLocked(c *clusterqueue.QueueCommand) bool {
	const missing = clusterqueue.AttemptID(1 << 40)
	switch c.Kind {
	case clusterqueue.AckMessage, clusterqueue.DropMessage:
		c.Attempt = missing
		return true
	case clusterqueue.SettleBatch, clusterqueue.AckAndClaim:
		if len(c.Attempts) == 0 {
			return false
		}
		attempts := slices.Clone(c.Attempts)
		attempts[r.rng.Intn(len(attempts))] = missing
		c.Attempts = attempts
		return true
	}
	return false
}

func (r *propRuntime) record(c clusterqueue.QueueCommand, data []byte) {
	resp, err := clusterqueue.DecodeResponse(data)
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch c.Kind {
	case clusterqueue.AckMessage, clusterqueue.DropMessage:
		if resp.Err() == nil {
			r.committed[c.Attempt] = true
		}
	case clusterqueue.SettleBatch:
		for _, a := range c.Attempts[:min(int(resp.Count), len(c.Attempts))] {
			r.committed[a] = true
		}
	case clusterqueue.AckAndClaim:
		for _, a := range c.Attempts[:min(int(resp.Settled), len(c.Attempts))] {
			r.committed[a] = true
		}
	}
}

// WaitQueueReady is a readiness wait that blocks on an empty queue until a
// message is ready or the wait is canceled (I8). Nothing else ends it, so a
// settlement queued without canceling it stays queued through the next
// quiescence, where no publish ends the wait, and fails I3 there.
func (r *propRuntime) WaitQueueReady(ctx context.Context, queue string, _ clusterqueue.QueueID) error {
	for {
		if info, err := r.b.describe(ctx, queue); err == nil && info.Ready != 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Microsecond):
		}
	}
}

// pauseLosses ends the leader loss in progress and starts no other until the
// returned resume, so every command accepted meanwhile commits and is
// answered, except the one armGap drops.
func (r *propRuntime) pauseLosses() (resume func()) {
	r.mu.Lock()
	r.forcing, r.lossLeft = true, 0
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		r.forcing = false
		r.mu.Unlock()
	}
}

// armGap forces the next leader loss (gapHold) and returns its release, which
// lets the dropped command's reply come back as lost. The caller has paused
// the other losses.
func (r *propRuntime) armGap() (release func()) {
	hold := make(chan struct{})
	r.mu.Lock()
	r.gapHold, r.gapTaken = hold, false
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		if r.gapHold == hold {
			r.gapHold = nil
		}
		r.mu.Unlock()
		close(hold)
	}
}

func (r *propRuntime) gapDropped() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gapTaken
}

func (r *propRuntime) gapRefusals() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gaps
}

// sessionsIdle reports whether no consumer session has a command in flight, a
// replay included. A session whose lock is held may be completing one, so it
// counts as busy. A session's lock is taken before broker.mu, never under it.
func (b *ClusterBroker) sessionsIdle() bool {
	b.mu.Lock()
	sessions := make([]*clusterSession, 0, len(b.consumers))
	for _, entry := range b.consumers {
		sessions = append(sessions, entry.session)
	}
	b.mu.Unlock()
	for _, s := range sessions {
		if !s.mu.TryLock() {
			return false
		}
		busy := len(s.window) != 0
		s.mu.Unlock()
		if busy {
			return false
		}
	}
	return true
}

// parkedBehindSettle names a consumer whose readiness wait is parked while
// settlements sit queued: the push that queued them never woke it (I8). A
// session's lock is taken before broker.mu, never under it.
func (b *ClusterBroker) parkedBehindSettle() string {
	b.mu.Lock()
	sessions := make(map[string]*clusterSession, len(b.consumers))
	for id, entry := range b.consumers {
		sessions[id] = entry.session
	}
	b.mu.Unlock()
	for id, s := range sessions {
		s.mu.Lock()
		parked := s.readyWait != nil
		s.mu.Unlock()
		if parked && s.settles.pending() {
			return id
		}
	}
	return ""
}

// --- the client side ---

type msgState int

const (
	mReady msgState = iota
	mOut
	mAcked
	mDropped
)

type pmsg struct {
	id       int
	state    msgState
	attempt  clusterqueue.AttemptID
	session  clusterqueue.SessionID
	resolved bool
}

type pentry struct {
	msg   *pmsg
	ep    *pepoch
	ghost bool // its consumer ended: the server requeued it and ignores an ack
}

type pchan struct {
	id       uint16
	prefetch uint16
	entries  map[uint64]*pentry // outstanding tags the client has seen
	taken    map[uint64]bool    // tags the server has taken
	dead     bool
}

type pepoch struct {
	tag   string
	ch    *pchan
	ended bool
	// cancelled: the client's basic.cancel was answered. The epoch takes no
	// more deliveries, and its unacked ones stay live on the channel.
	cancelled bool
	// prefetch is the channel prefetch when the consumer was created. basic.qos
	// never changes it afterwards (RabbitMQ rabbit_channel basic.qos sets only
	// consumer_prefetch, read by the next basic.consume).
	prefetch uint16
	// swept: a settlement of every outstanding tag was sent after the epoch
	// ended. A delivery of it read later may or may not have been covered.
	swept bool
}

type pevKind int

const (
	evDeliver pevKind = iota
	evConsumeOK
	evCancelOK
	evServerCancel
	evQosOK
	evRecoverOK
	evOpenOK
	evCloseOK
	evChannelClose
	evConnClose
)

type pev struct {
	kind          pevKind
	ch            uint16
	consumer      string
	tag           uint64
	body          string
	code          uint16
	text          string
	class, method uint16
	attempt       clusterqueue.AttemptID
	session       clusterqueue.SessionID
	resolved      bool
}

type pmodel struct {
	t    *testing.T
	h    *frameHarness
	rt   *propRuntime
	rng  *rand.Rand
	seed int64
	mode string

	evMu   sync.Mutex
	evs    []pev
	evWake chan struct{}

	msgs      []*pmsg
	chans     map[uint16]*pchan
	cur       *pchan
	epochs    map[string]*pepoch
	live      *pepoch
	nextCh    uint16
	nextTag   int
	consumes  int
	qosOK     int
	recoverOK int
	ghostsSet int // ghost settlements sent, a floor for LateSettlesIgnored
	openOK    map[uint16]bool
	closeOK   map[uint16]bool
	cancelOK  map[string]bool

	exp      *pexp
	step     int
	lateFrom int
	stats    map[string]int
	mustRun  []string
	trace    []string
}

type pexp struct {
	ch     uint16
	tag    uint64
	method uint16
	done   bool
}

func (m *pmodel) fail(inv, format string, args ...any) {
	m.t.Helper()
	m.t.Fatalf("%s violated: %s\nmode %s seed %d, step %d\nrecent operations:\n  %s", inv, fmt.Sprintf(format, args...),
		m.mode, m.seed, m.step, strings.Join(m.trace, "\n  "))
}

func (m *pmodel) note(format string, args ...any) {
	m.trace = append(m.trace, fmt.Sprintf(format, args...))
	if len(m.trace) > 24 {
		m.trace = m.trace[1:]
	}
}

// --- frame reader ---

func shortString(p []byte) string {
	if len(p) == 0 || 1+int(p[0]) > len(p) {
		return ""
	}
	return string(p[1 : 1+int(p[0])])
}

func (m *pmodel) emit(ev pev) {
	m.evMu.Lock()
	m.evs = append(m.evs, ev)
	m.evMu.Unlock()
	select {
	case m.evWake <- struct{}{}:
	default:
	}
}

// resolve finds the attempt and session behind a delivery the server just wrote.
func (m *pmodel) resolve(ch uint16, tag uint64) (clusterqueue.AttemptID, clusterqueue.SessionID, bool) {
	v, ok := m.h.conn.Channels.Load(ch)
	if !ok {
		return 0, 0, false
	}
	ref, ok := v.(*protocol.Channel).ResolveWireTag(tag)
	if !ok {
		return 0, 0, false
	}
	b := m.h.b
	b.mu.Lock()
	defer b.mu.Unlock()
	d, ok := b.deliveries[ref.MsgID]
	if !ok {
		return 0, 0, false
	}
	return d.Attempt, d.Session.id, true
}

func (m *pmodel) readFrames() {
	for frame := range m.h.out {
		class, method, ok := methodIDs(frame)
		if !ok {
			continue
		}
		payload := frame.Payload[4:]
		ev := pev{ch: frame.Channel}
		switch {
		case class == 60 && method == 60:
			deliver := &protocol.BasicDeliverMethod{}
			if deliver.Deserialize(payload) != nil {
				continue
			}
			header, ok1 := <-m.h.out
			body, ok2 := <-m.h.out
			if !ok1 || !ok2 || header.Type != protocol.FrameHeader || body.Type != protocol.FrameBody {
				return
			}
			ev.kind, ev.consumer, ev.tag, ev.body = evDeliver, deliver.ConsumerTag, deliver.DeliveryTag, string(body.Payload)
			ev.attempt, ev.session, ev.resolved = m.resolve(frame.Channel, deliver.DeliveryTag)
		case class == 60 && method == 21:
			ev.kind, ev.consumer = evConsumeOK, shortString(payload)
		case class == 60 && method == 31:
			ev.kind, ev.consumer = evCancelOK, shortString(payload)
		case class == 60 && method == 30:
			ev.kind, ev.consumer = evServerCancel, shortString(payload)
		case class == 60 && method == 11:
			ev.kind = evQosOK
		case class == 60 && method == 111:
			ev.kind = evRecoverOK
		case class == 20 && method == 11:
			ev.kind = evOpenOK
		case class == 20 && method == protocol.ChannelCloseOK:
			ev.kind = evCloseOK
		case class == 20 && method == protocol.ChannelClose:
			closeMethod := &protocol.ConnectionCloseMethod{}
			if closeMethod.Deserialize(payload) != nil {
				continue
			}
			ev.kind, ev.code, ev.text, ev.class, ev.method = evChannelClose, closeMethod.ReplyCode, closeMethod.ReplyText, closeMethod.ClassID, closeMethod.MethodID
		case class == 10 && method == protocol.ConnectionClose:
			closeMethod := &protocol.ConnectionCloseMethod{}
			if closeMethod.Deserialize(payload) != nil {
				continue
			}
			ev.kind, ev.code, ev.text, ev.class, ev.method = evConnClose, closeMethod.ReplyCode, closeMethod.ReplyText, closeMethod.ClassID, closeMethod.MethodID
		default:
			continue
		}
		m.emit(ev)
	}
}

// --- event handling ---

func (m *pmodel) poll() {
	m.evMu.Lock()
	evs := m.evs
	m.evs = nil
	m.evMu.Unlock()
	for _, ev := range evs {
		m.apply(ev)
	}
	if v := m.rt.takeViolation(); v != "" {
		m.fail(v[:strings.Index(v, ":")], "%s", v[strings.Index(v, ":")+2:])
	}
	if m.h.conn.Closed.Load() {
		m.fail("I6", "the connection closed")
	}
}

func (m *pmodel) until(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for {
		m.poll()
		if cond() {
			return true
		}
		left := time.Until(deadline)
		if left <= 0 {
			return false
		}
		select {
		case <-m.evWake:
		case <-time.After(min(left, time.Millisecond)):
		}
	}
}

func (m *pmodel) mustUntil(d time.Duration, inv, what string, cond func() bool) {
	m.t.Helper()
	if !m.until(d, cond) {
		m.fail(inv, "timed out waiting for %s", what)
	}
}

func (m *pmodel) apply(ev pev) {
	switch ev.kind {
	case evDeliver:
		m.onDeliver(ev)
	case evConsumeOK:
	case evCancelOK:
		m.cancelOK[ev.consumer] = true
		m.cancelEpoch(ev.consumer)
	case evServerCancel:
		m.endEpoch(ev.consumer)
	case evQosOK:
		m.qosOK++
	case evRecoverOK:
		m.recoverOK++
	case evOpenOK:
		m.openOK[ev.ch] = true
	case evCloseOK:
		m.closeOK[ev.ch] = true
		m.channelDied(ev.ch)
	case evChannelClose:
		m.onChannelClose(ev)
	case evConnClose:
		m.fail("I6", "connection.close %d %q (class %d method %d)", ev.code, ev.text, ev.class, ev.method)
	}
}

func (m *pmodel) liveCount(ep *pepoch) int {
	n := 0
	for _, e := range ep.ch.entries {
		if e.ep == ep && !e.ghost {
			n++
		}
	}
	return n
}

func (m *pmodel) onDeliver(ev pev) {
	c := m.chans[ev.ch]
	if c == nil || c.dead {
		return
	}
	ep := m.epochs[ev.consumer]
	if ep == nil {
		m.fail("I1", "delivery for unknown consumer %q", ev.consumer)
	}
	id, err := strconv.Atoi(strings.TrimPrefix(ev.body, "m"))
	if err != nil || id >= len(m.msgs) {
		m.fail("I1", "delivery of unknown message %q", ev.body)
	}
	msg := m.msgs[id]
	if ep.cancelled {
		m.fail("I1", "message %d delivered on tag %d to consumer %s after its basic.cancel-ok", id, ev.tag, ep.tag)
	}
	if ep.ended {
		// Written just before the server ended the consumer; it requeued this one.
		if !ep.swept {
			c.entries[ev.tag] = &pentry{msg: msg, ep: ep, ghost: true}
		}
		return
	}
	switch msg.state {
	case mAcked, mDropped:
		if !m.rt.lost(msg) {
			m.fail("I1", "message %d was settled (state %d) with no injected failure behind it, yet it was delivered again on tag %d", id, msg.state, ev.tag)
		}
		m.stats["redelivered_after_failure"]++
	case mOut:
		m.fail("I1", "message %d was delivered again on tag %d while still unacked", id, ev.tag)
	}
	msg.state = mOut
	msg.attempt, msg.session, msg.resolved = ev.attempt, ev.session, ev.resolved
	c.entries[ev.tag] = &pentry{msg: msg, ep: ep}
	if n := m.liveCount(ep); n > int(ep.prefetch) {
		m.fail("I4", "%d unacked deliveries on consumer %s with prefetch %d", n, ep.tag, ep.prefetch)
	}
}

// endEpoch is the consumer going away on the server (a failed session's
// basic.cancel): its unacked deliveries were requeued, but the client still
// holds their tags.
func (m *pmodel) endEpoch(consumer string) {
	ep := m.epochs[consumer]
	if ep == nil {
		m.fail("I6", "cancel for unknown consumer %q", consumer)
	}
	if ep.ended {
		return
	}
	ep.ended = true
	if m.live == ep {
		m.live = nil
	}
	for _, e := range ep.ch.entries {
		if e.ep == ep && !e.ghost {
			e.ghost = true
			if e.msg.state == mOut {
				e.msg.state = mReady
			}
		}
	}
}

// cancelEpoch is the client's basic.cancel answered: the consumer takes no
// more deliveries, and the channel keeps its unacked ones (RabbitMQ 4.4).
func (m *pmodel) cancelEpoch(consumer string) {
	ep := m.epochs[consumer]
	if ep == nil {
		m.fail("I6", "cancel-ok for unknown consumer %q", consumer)
	}
	if ep.ended {
		return
	}
	ep.ended, ep.cancelled = true, true
	if m.live == ep {
		m.live = nil
	}
}

func (m *pmodel) channelDied(id uint16) {
	c := m.chans[id]
	if c == nil || c.dead {
		return
	}
	c.dead = true
	for _, e := range c.entries {
		if !e.ghost && e.msg.state == mOut {
			e.msg.state = mReady
		}
	}
	c.entries = map[uint64]*pentry{}
	for _, ep := range m.epochs {
		if ep.ch == c {
			ep.ended = true
		}
	}
	if m.live != nil && m.live.ch == c {
		m.live = nil
	}
}

func (m *pmodel) onChannelClose(ev pev) {
	exp := m.exp
	if exp == nil || exp.ch != ev.ch || exp.done {
		m.fail("I2", "channel %d closed by the server with %d %q (class %d method %d) where the model has every tag known",
			ev.ch, ev.code, ev.text, ev.class, ev.method)
	}
	want := fmt.Sprintf("unknown delivery tag %d", exp.tag)
	if ev.code != 406 || !strings.Contains(ev.text, "PRECONDITION_FAILED - "+want) || ev.class != 60 || ev.method != exp.method {
		m.fail("I2", "wanted 406 %q on method %d, got %d %q (class %d method %d)", want, exp.method, ev.code, ev.text, ev.class, ev.method)
	}
	exp.done = true
	m.channelDied(ev.ch)
	m.h.push(protocol.EncodeMethodFrameForChannel(ev.ch, 20, protocol.ChannelCloseOK, nil))
}

// --- expectations ---

func (m *pmodel) published() int { return len(m.msgs) }

// expected is what the model predicts once everything in flight has landed:
// the messages left (ready + unacked), and how many of those the client holds
// (the live consumer's and the cancelled ones' on the open channel).
func (m *pmodel) expected() (total, out uint64) {
	removed := 0
	for _, msg := range m.msgs {
		if (msg.state == mAcked || msg.state == mDropped) && !m.rt.lost(msg) {
			removed++
		}
	}
	if m.alive() {
		out = uint64(len(m.liveTags()))
	}
	return uint64(m.published() - removed), out
}

func (m *pmodel) quiesce() {
	var info clusterqueue.QueueInfo
	var total, out uint64
	ok := m.until(5*time.Second, func() bool {
		total, out = m.expected()
		var err error
		info, err = m.h.b.describe(context.Background(), propQueue)
		if err != nil || info.Ready+info.Unacknowledged != total {
			return false
		}
		return info.Unacknowledged == out
	})
	if !ok {
		if id := m.h.b.parkedBehindSettle(); id != "" {
			m.fail("I8", "consumer %s has settlements queued behind its parked readiness wait", id)
		}
		b := m.h.b
		b.mu.Lock()
		detail := fmt.Sprintf("%d broker deliveries", len(b.deliveries))
		for id, entry := range b.consumers {
			detail += fmt.Sprintf(", consumer %s holds %d credit %d queued %d", id, entry.session.holds.Load(), entry.credit.Load(), entry.session.settles.size())
		}
		b.mu.Unlock()
		m.fail("I3", "ready %d unacked %d; the model expects %d left, %d of them held by the client; published %d; %s",
			info.Ready, info.Unacknowledged, total, out, m.published(), detail)
	}
}

// letDeliver gives the dispatcher a moment to hand over what the consumer's
// window and the queue allow, so operations find tags to settle.
func (m *pmodel) letDeliver() {
	if !m.alive() || m.live == nil {
		return
	}
	ep := m.live
	m.until(2*time.Millisecond, func() bool {
		total, out := m.expected()
		return int(ep.prefetch) <= m.liveCount(ep) || total <= out
	})
}

// --- sending ---

func (m *pmodel) push(f *protocol.Frame) { m.h.push(f) }

func (m *pmodel) must(payload []byte, err error) []byte {
	m.t.Helper()
	if err != nil {
		m.t.Fatal(err)
	}
	return payload
}

func (m *pmodel) sendQos(c *pchan, p uint16) {
	m.push(protocol.EncodeMethodFrameForChannel(c.id, 60, protocol.BasicQos,
		m.must((&protocol.BasicQosMethod{PrefetchCount: p}).Serialize())))
}

func (m *pmodel) setQos(p uint16) {
	c := m.cur
	before := m.qosOK
	m.sendQos(c, p)
	m.mustUntil(5*time.Second, "I6", "basic.qos-ok", func() bool { return m.qosOK > before })
	c.prefetch = p
}

// barrier is a round trip through the frame processor: when it returns, every
// frame sent before it has been handled.
func (m *pmodel) barrier() {
	before := m.qosOK
	m.sendQos(m.cur, m.cur.prefetch)
	m.mustUntil(5*time.Second, "I6", "basic.qos-ok barrier", func() bool { return m.qosOK > before })
}

func (m *pmodel) publish(n int) {
	for range n {
		id := len(m.msgs)
		m.msgs = append(m.msgs, &pmsg{id: id})
		if err := m.h.b.PublishMessage("", propQueue, &protocol.Message{Body: []byte("m" + strconv.Itoa(id))}); err != nil {
			m.t.Fatal(err)
		}
	}
}

func (m *pmodel) consume() {
	m.nextTag++
	tag := "c" + strconv.Itoa(m.nextTag)
	ep := &pepoch{tag: tag, ch: m.cur, prefetch: m.cur.prefetch}
	m.epochs[tag] = ep
	m.live = ep
	m.consumes++
	m.push(protocol.EncodeMethodFrameForChannel(m.cur.id, 60, protocol.BasicConsume,
		m.must((&protocol.BasicConsumeMethod{Queue: propQueue, ConsumerTag: tag}).Serialize())))
}

func (m *pmodel) liveTags() []uint64 {
	var tags []uint64
	for tag, e := range m.cur.entries {
		if !e.ghost {
			tags = append(tags, tag)
		}
	}
	slices.Sort(tags)
	return tags
}

// cancelledTags are the live tags of consumers the client cancelled.
func (m *pmodel) cancelledTags() []uint64 {
	var tags []uint64
	for tag, e := range m.cur.entries {
		if !e.ghost && e.ep.cancelled {
			tags = append(tags, tag)
		}
	}
	slices.Sort(tags)
	return tags
}

func (m *pmodel) ghostTags() []uint64 {
	var tags []uint64
	for tag, e := range m.cur.entries {
		if e.ghost {
			tags = append(tags, tag)
		}
	}
	slices.Sort(tags)
	return tags
}

func (m *pmodel) alive() bool { return m.cur != nil && !m.cur.dead }

// settle sends one single-tag settlement and applies its effect to the model.
// how is ack, nack_drop, reject_drop, nack_requeue or reject_requeue.
func (m *pmodel) settle(tag uint64, how string) {
	c := m.cur
	e := c.entries[tag]
	switch how {
	case "ack":
		m.push(encodeAckFrame(m.t, c.id, tag, false))
	case "nack_drop":
		m.push(encodeNackFrame(m.t, c.id, tag, false, false))
	case "reject_drop":
		m.push(encodeRejectFrame(m.t, c.id, tag, false))
	case "nack_requeue":
		m.push(encodeNackFrame(m.t, c.id, tag, false, true))
	case "reject_requeue":
		m.push(encodeRejectFrame(m.t, c.id, tag, true))
	}
	delete(c.entries, tag)
	c.taken[tag] = true
	if e.ghost {
		m.ghostsSet++
		return
	}
	switch how {
	case "ack":
		e.msg.state = mAcked
	case "nack_drop", "reject_drop":
		e.msg.state = mDropped
	default:
		e.msg.state = mReady
	}
}

// settleMultiple sends one multiple=true settlement of every tag up to upto
// (0 means all, for ack) and applies it to the model. Covered ghosts are
// ignored by the server.
func (m *pmodel) settleMultiple(upto uint64, how string) {
	c := m.cur
	covered := m.sweep(upto)
	switch how {
	case "ack":
		m.push(encodeAckFrame(m.t, c.id, upto, true))
	case "nack_drop":
		m.push(encodeNackFrame(m.t, c.id, upto, true, false))
	case "nack_requeue":
		m.push(encodeNackFrame(m.t, c.id, upto, true, true))
	}
	for _, e := range covered {
		switch how {
		case "ack":
			e.msg.state = mAcked
		case "nack_drop":
			e.msg.state = mDropped
		default:
			e.msg.state = mReady
		}
	}
}

// sweep takes every tag up to upto (0 means all) off the current channel and
// returns the live entries among them; the ghosts are counted. A sweep of all
// tags also covers ghosts the client hasn't read yet, so those are dropped
// from the model when they arrive.
func (m *pmodel) sweep(upto uint64) []*pentry {
	c := m.cur
	var live []*pentry
	for _, tag := range sortedKeys(c.entries) {
		if upto != 0 && tag > upto {
			continue
		}
		e := c.entries[tag]
		delete(c.entries, tag)
		c.taken[tag] = true
		if e.ghost {
			m.ghostsSet++
		} else {
			live = append(live, e)
		}
	}
	if upto == 0 {
		for _, ep := range m.epochs {
			if ep.ch == c && ep.ended {
				ep.swept = true
			}
		}
	}
	return live
}

// expect406 sends a frame the model knows names an unknown tag, then waits for
// the server's channel.close and checks it.
func (m *pmodel) expect406(frame *protocol.Frame, tag uint64, method uint16) {
	m.exp = &pexp{ch: m.cur.id, tag: tag, method: method}
	exp := m.exp
	m.push(frame)
	m.mustUntil(5*time.Second, "I2", fmt.Sprintf("channel.close 406 for unknown delivery tag %d", tag), func() bool { return exp.done })
	m.exp = nil
}

// withTimedHold holds every settle and claim commit for a few milliseconds
// while fn sends frames, so acks are queued and uncommitted when fn's last
// frame arrives.
func (m *pmodel) withTimedHold(fn func()) {
	g := newHoldGate()
	m.rt.setGate(g)
	timer := time.AfterFunc(time.Duration(2+m.rng.Intn(3))*time.Millisecond, g.release)
	defer func() {
		timer.Stop()
		g.release()
		m.rt.setGate(nil)
	}()
	fn()
}

func (m *pmodel) pickLive(n int) []uint64 {
	tags := m.liveTags()
	m.rng.Shuffle(len(tags), func(i, j int) { tags[i], tags[j] = tags[j], tags[i] })
	return tags[:min(n, len(tags))]
}

// pickRunning picks up to n live tags of the running consumer. Only its
// settlements are queued: a cancelled consumer has no dispatcher to commit a
// queue, so its settlements commit synchronously, as basic.get's do, and the
// held-commit and injected-failure operations do not apply to them.
func (m *pmodel) pickRunning(n int) []uint64 {
	var tags []uint64
	for tag, e := range m.cur.entries {
		if !e.ghost && e.ep == m.live {
			tags = append(tags, tag)
		}
	}
	slices.Sort(tags)
	m.rng.Shuffle(len(tags), func(i, j int) { tags[i], tags[j] = tags[j], tags[i] })
	return tags[:min(n, len(tags))]
}

func (m *pmodel) running(n int) bool {
	return m.alive() && m.live != nil && len(m.pickRunning(n)) >= n
}

// windowReady is true when a live consumer exists whose window can be filled,
// leaving the server no live tag the client hasn't seen.
func (m *pmodel) windowReady() bool {
	return m.alive() && m.live != nil
}

func (m *pmodel) fillWindow() {
	need := int(m.live.prefetch)
	m.publish(need)
	ep := m.live
	m.mustUntil(5*time.Second, "I3", fmt.Sprintf("the consumer to fill its window of %d", need),
		func() bool { return m.liveCount(ep) == need })
	// A server that handed over more than its credit would show it now.
	m.until(2*time.Millisecond, func() bool { return false })
}

// --- operations ---

type pop struct {
	name   string
	weight int
	ok     func() bool
	run    func()
}

func (m *pmodel) ops() []pop {
	live := func(n int) func() bool {
		return func() bool { return m.alive() && len(m.liveTags()) >= n }
	}
	ghosts := func() bool { return m.alive() && len(m.ghostTags()) > 0 }
	return []pop{
		{"publish", 30, func() bool { return true }, func() { m.publish(1 + m.rng.Intn(4)) }},
		{"ack", 40, live(1), func() { m.settle(m.pickLive(1)[0], "ack") }},
		{"ack_burst", 20, live(2), func() {
			for _, tag := range m.pickLive(2 + m.rng.Intn(4)) {
				m.settle(tag, "ack")
			}
		}},
		{"dup_ack", 3, func() bool { return m.alive() && len(m.cur.taken) > 0 }, func() {
			tag := m.anyTaken()
			switch m.rng.Intn(3) {
			case 0:
				m.expect406(encodeAckFrame(m.t, m.cur.id, tag, false), tag, protocol.BasicAck)
			case 1:
				m.expect406(encodeNackFrame(m.t, m.cur.id, tag, false, false), tag, protocol.BasicNack)
			default:
				m.expect406(encodeRejectFrame(m.t, m.cur.id, tag, false), tag, protocol.BasicReject)
			}
		}},
		{"unknown_ack", 2, m.alive, func() {
			tag := uint64(1<<40) + uint64(m.rng.Intn(100))
			if m.rng.Intn(2) == 0 {
				m.expect406(encodeAckFrame(m.t, m.cur.id, tag, false), tag, protocol.BasicAck)
			} else {
				m.expect406(encodeNackFrame(m.t, m.cur.id, tag, false, true), tag, protocol.BasicNack)
			}
		}},
		{"multiple_unknown", 2, m.alive, func() {
			tag := uint64(1<<40) + uint64(m.rng.Intn(100))
			if len(m.cur.taken) > 0 && m.rng.Intn(2) == 0 {
				tag = m.anyTaken()
			}
			m.expect406(encodeAckFrame(m.t, m.cur.id, tag, true), tag, protocol.BasicAck)
		}},
		{"multiple_ack", 6, live(2), func() {
			tags := m.liveTags()
			m.settleMultiple(tags[m.rng.Intn(len(tags))], "ack")
		}},
		{"multiple_zero", 3, m.windowReady, func() {
			m.fillWindow()
			m.settleMultiple(0, "ack")
		}},
		{"nack_multiple", 3, live(2), func() {
			tags := m.liveTags()
			how := "nack_drop"
			if m.rng.Intn(2) == 0 {
				how = "nack_requeue"
			}
			m.settleMultiple(tags[m.rng.Intn(len(tags))], how)
		}},
		{"nack_drop", 6, live(1), func() { m.settle(m.pickLive(1)[0], "nack_drop") }},
		{"reject_drop", 4, live(1), func() { m.settle(m.pickLive(1)[0], "reject_drop") }},
		{"nack_requeue", 5, live(1), func() { m.settle(m.pickLive(1)[0], "nack_requeue") }},
		{"reject_requeue", 4, live(1), func() { m.settle(m.pickLive(1)[0], "reject_requeue") }},
		{"ghost_ack", 8, ghosts, func() {
			ghosts := m.ghostTags()
			how := []string{"ack", "nack_drop", "reject_drop", "nack_requeue", "reject_requeue"}[m.rng.Intn(5)]
			m.settle(ghosts[m.rng.Intn(len(ghosts))], how)
		}},
		{"ghost_multiple", 4, ghosts, func() {
			// Any top tag at or above the oldest ghost covers at least one ghost.
			var tops []uint64
			for _, tag := range sortedKeys(m.cur.entries) {
				if tag >= m.ghostTags()[0] {
					tops = append(tops, tag)
				}
			}
			how := []string{"ack", "nack_drop", "nack_requeue"}[m.rng.Intn(3)]
			m.settleMultiple(tops[m.rng.Intn(len(tops))], how)
		}},
		{"cancelled_settle", 6, func() bool { return m.alive() && len(m.cancelledTags()) > 0 }, func() {
			tags := m.cancelledTags()
			how := []string{"ack", "nack_drop", "reject_drop", "nack_requeue", "reject_requeue"}[m.rng.Intn(5)]
			m.settle(tags[m.rng.Intn(len(tags))], how)
		}},
		{"recover", 2, m.windowReady, m.recover},
		{"ghost_recover", 6, func() bool { return m.windowReady() && ghosts() }, m.recover},
		{"qos", 4, m.alive, func() {
			choices := []uint16{1, 2, 3, 4, 6, 8}
			p := choices[m.rng.Intn(len(choices))]
			for p == m.cur.prefetch {
				p = choices[m.rng.Intn(len(choices))]
			}
			m.setQos(p)
		}},
		{"cancel", 3, func() bool { return m.alive() && m.live != nil }, func() {
			ep := m.live
			do := func() {
				m.push(protocol.EncodeMethodFrameForChannel(m.cur.id, 60, protocol.BasicCancel,
					m.must((&protocol.BasicCancelMethod{ConsumerTag: ep.tag}).Serialize())))
				m.mustUntil(5*time.Second, "I6", "basic.cancel-ok", func() bool { return m.cancelOK[ep.tag] })
			}
			if m.rng.Intn(2) == 0 && len(m.liveTags()) > 0 {
				m.withTimedHold(func() {
					for _, tag := range m.pickLive(1 + m.rng.Intn(3)) {
						m.settle(tag, "ack")
					}
					do()
				})
				return
			}
			do()
		}},
		{"consume", 40, func() bool { return m.alive() && m.live == nil }, func() {
			m.consume()
			if m.consumes > 1 {
				m.stats["reconsume"]++
			}
		}},
		{"chan_close", 2, m.alive, func() {
			c := m.cur
			do := func() {
				m.push(protocol.EncodeMethodFrameForChannel(c.id, 20, protocol.ChannelClose, nil))
				m.mustUntil(5*time.Second, "I6", "channel.close-ok", func() bool { return m.closeOK[c.id] })
			}
			if m.rng.Intn(2) == 0 && len(m.liveTags()) > 0 {
				m.withTimedHold(func() {
					for _, tag := range m.pickLive(1 + m.rng.Intn(3)) {
						m.settle(tag, "ack")
					}
					do()
				})
				return
			}
			do()
		}},
		{"reopen", 1000, func() bool { return !m.alive() }, func() {
			id := m.nextCh
			m.nextCh++
			c := &pchan{id: id, entries: map[uint64]*pentry{}, taken: map[uint64]bool{}}
			m.chans[id] = c
			m.push(protocol.EncodeMethodFrameForChannel(id, 20, protocol.ChannelOpen,
				m.must((&protocol.ChannelOpenMethod{}).Serialize())))
			m.mustUntil(5*time.Second, "I6", "channel.open-ok", func() bool { return m.openOK[id] })
			m.cur = c
			choices := []uint16{1, 2, 3, 4, 6, 8}
			m.setQos(choices[m.rng.Intn(len(choices))])
			m.consume()
			m.stats["reconsume"]++
		}},
		{"held", 3, func() bool { return m.running(1) }, func() {
			m.barrier()
			g := newHoldGate()
			m.rt.setGate(g)
			defer func() {
				g.release()
				m.rt.setGate(nil)
			}()
			for _, tag := range m.pickRunning(1 + m.rng.Intn(3)) {
				m.settle(tag, "ack")
			}
			before := m.qosOK
			m.sendQos(m.cur, m.cur.prefetch)
			if !m.until(time.Second, func() bool { return m.qosOK > before }) {
				m.fail("I7", "the frame processor did not answer basic.qos while a settlement commit was held")
			}
		}},
		{"failure", 3, func() bool { return m.running(2) }, func() {
			ep := m.live
			m.barrier()
			before := m.rt.firedCount()
			m.rt.arm()
			defer m.rt.disarm()
			for _, tag := range m.pickRunning(1 + m.rng.Intn(3)) {
				m.settle(tag, "ack")
			}
			m.mustUntil(5*time.Second, "I3", "the injected failure to fire on a queued settlement",
				func() bool { return m.rt.firedCount() > before })
			m.mustUntil(5*time.Second, "I6", "the server's basic.cancel after the session failed", func() bool { return ep.ended })
		}},
		// A forced leader loss drops a command from the log while the next one
		// is already on its way, so the leader refuses that one for the gap. An
		// ack whose reply is held keeps the session busy while two settlements
		// of different kinds queue behind it, so they go out as two commands.
		{"gap", 3, func() bool { return m.rt.window && m.running(3) }, func() {
			m.barrier()
			// The forced loss must drop a new command with a new one behind
			// it. A replay left by an earlier loss would take the drop
			// instead, and no new command passes a replay before it is
			// answered, so no gap would follow. No loss starts from here, and
			// the session first finishes what it has in flight.
			resume := m.rt.pauseLosses()
			defer resume()
			m.mustUntil(10*time.Second, "I5", "the session's replays to finish before the forced leader loss", m.h.b.sessionsIdle)
			before := m.rt.gapRefusals()
			tags := m.pickRunning(3)
			g := newHoldGate()
			m.rt.setGate(g)
			defer func() {
				g.release()
				m.rt.setGate(nil)
			}()
			m.settle(tags[0], "ack")
			m.mustUntil(10*time.Second, "I7", "the held ack's commit to be in flight", func() bool { return m.rt.gated.Load() > 0 })
			release := m.rt.armGap()
			defer release()
			m.settle(tags[1], "ack")
			m.settle(tags[2], "nack_drop")
			// Frames are processed in order, so once basic.qos is answered both
			// settlements are queued, while the held ack still holds the session.
			m.barrier()
			g.release()
			m.rt.setGate(nil)
			m.mustUntil(10*time.Second, "I5", "the forced leader loss to drop a session command", m.rt.gapDropped)
			m.mustUntil(10*time.Second, "I5", "the session's next command to be refused for the gap",
				func() bool { return m.rt.gapRefusals() > before })
		}},
		{"quiesce", 3, func() bool { return true }, m.quiesce},
	}
}

// recover sends basic.recover, which requeues every live delivery on the
// channel and ignores the ghosts.
func (m *pmodel) recover() {
	m.fillWindow()
	before := m.recoverOK
	m.push(protocol.EncodeMethodFrameForChannel(m.cur.id, 60, protocol.BasicRecover,
		m.must((&protocol.BasicRecoverMethod{Requeue: true}).Serialize())))
	for _, e := range m.sweep(0) {
		e.msg.state = mReady
	}
	m.mustUntil(5*time.Second, "I6", "basic.recover-ok", func() bool { return m.recoverOK > before })
}

func (m *pmodel) anyTaken() uint64 {
	tags := make([]uint64, 0, len(m.cur.taken))
	for tag := range m.cur.taken {
		tags = append(tags, tag)
	}
	slices.Sort(tags)
	return tags[m.rng.Intn(len(tags))]
}

func (m *pmodel) pick(all []pop) *pop {
	byName := func(name string) *pop {
		for i := range all {
			if all[i].name == name {
				return &all[i]
			}
		}
		return nil
	}
	if op := byName("reopen"); op.ok() {
		return op
	}
	if len(m.mustRun) > 0 && (m.rng.Intn(8) == 0 || m.step >= m.lateFrom) {
		if op := m.towardLeftover(byName); op != nil {
			return op
		}
		for _, name := range m.mustRun {
			if op := byName(name); op.ok() {
				return op
			}
		}
	}
	total := 0
	for i := range all {
		if all[i].ok() {
			total += all[i].weight
		}
	}
	n := m.rng.Intn(total)
	for i := range all {
		if !all[i].ok() {
			continue
		}
		if n < all[i].weight {
			return &all[i]
		}
		n -= all[i].weight
	}
	return &all[0]
}

// propLeftoverOps act on the deliveries an ended consumer left on the channel,
// so they can run only after the op that ends it: a session failure leaves
// ghosts, a basic.cancel leaves cancelled deliveries, and only if the consumer
// still held some; an ending op that settled them all is steered again. Left
// to the weights, whether any are there when such an op is drawn is luck, and
// short runs missed them.
var propLeftoverOps = map[string]string{
	"ghost_ack": "failure", "ghost_multiple": "failure", "ghost_recover": "failure",
	"cancelled_settle": "cancel",
}

// towardLeftover runs pending leftover ops before any other required op (the
// others may sweep the leftovers away) and, when none can run, returns the
// next op on the way: with leftovers, the consumer ghost_recover needs;
// without, the ending op, or the live consumer, prefetch and deliveries it
// needs. reopen comes first in pick, so the channel is alive here.
func (m *pmodel) towardLeftover(byName func(string) *pop) *pop {
	ender := ""
	for _, name := range m.mustRun {
		e, ok := propLeftoverOps[name]
		if !ok {
			continue
		}
		if op := byName(name); op.ok() {
			return op
		}
		if ender == "" {
			ender = e
		}
	}
	if ender == "" {
		return nil
	}
	leftovers := len(m.cancelledTags())
	if ender == "failure" {
		leftovers = len(m.ghostTags())
	}
	var next string
	switch {
	case leftovers > 0:
		next = "consume"
	case m.running(2):
		next = ender
	case m.cur.prefetch < 2:
		next = "qos"
	case m.live == nil:
		next = "consume"
	case m.live.prefetch < 2:
		next = "cancel" // basic.qos changes the prefetch of later consumers only
	default:
		next = "publish"
	}
	if op := byName(next); op.ok() {
		return op
	}
	return nil
}

func (m *pmodel) exec(op *pop) {
	m.note("%d %s (live %d ghosts %d prefetch %d)", m.step, op.name, len(m.liveTags()), len(m.ghostTags()), m.cur.prefetch)
	op.run()
	m.stats[op.name]++
	m.mustRun = slices.DeleteFunc(m.mustRun, func(n string) bool { return n == op.name })
}

// finish acks everything that is left and checks the queue empties.
func (m *pmodel) finish(all []pop) {
	m.note("finish")
	if !m.alive() {
		m.pick(all).run()
		m.stats["reopen"]++
	}
	if m.live == nil {
		m.consume()
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		m.poll()
		for _, tag := range sortedKeys(m.cur.entries) {
			m.settle(tag, "ack")
		}
		info, err := m.h.b.describe(context.Background(), propQueue)
		if err == nil && info.Ready == 0 && info.Unacknowledged == 0 && len(m.cur.entries) == 0 {
			break
		}
		if time.Now().After(deadline) {
			if id := m.h.b.parkedBehindSettle(); id != "" {
				m.fail("I8", "consumer %s has settlements queued behind its parked readiness wait", id)
			}
			m.fail("I3", "the queue did not drain: ready %d unacked %d, %d tags held", info.Ready, info.Unacknowledged, len(m.cur.entries))
		}
		time.Sleep(time.Millisecond)
	}
	m.quiesce()
	m.barrier()
	if late := m.h.b.LateSettlesIgnored(); late < uint64(m.ghostsSet) {
		m.fail("I6", "%d ghost settlements sent, but only %d counted as ignored", m.ghostsSet, late)
	}
	for _, msg := range m.msgs {
		if msg.state != mAcked && msg.state != mDropped {
			m.fail("I3", "message %d ended in state %d", msg.id, msg.state)
		}
		if m.rt.lost(msg) {
			m.fail("I3", "message %d is settled but its settlement never committed", msg.id)
		}
	}
}

func sortedKeys[V any](in map[uint64]V) []uint64 {
	keys := make([]uint64, 0, len(in))
	for k := range in {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

var propRequiredOps = []string{"publish", "ack", "ack_burst", "dup_ack", "unknown_ack", "multiple_unknown", "multiple_ack",
	"multiple_zero", "nack_multiple", "nack_drop", "reject_drop", "nack_requeue", "reject_requeue", "ghost_ack", "ghost_multiple", "cancelled_settle", "recover", "ghost_recover",
	"qos", "cancel", "consume", "chan_close", "reopen", "held", "failure", "quiesce"}

func runSettleProperty(t *testing.T, seed int64, applies, window bool, steps int) map[string]int {
	rt := newPropRuntime(seed, applies)
	var submitter ClusterSubmitter = rt
	if window {
		rt.window = true
	} else {
		// Without SubmitOrdered a session keeps one command in flight.
		submitter = struct {
			ClusterSubmitter
			clusterAckClaimCommand
			clusterQueueWaiter
		}{rt, rt, rt}
	}
	h := newFrameHarness(t, submitter, 4)
	rt.b = h.b
	h.declare(propQueue, nil)
	h.start()
	m := &pmodel{t: t, h: h, rt: rt, rng: rand.New(rand.NewSource(seed ^ 0x5eed)), seed: seed,
		mode: fmt.Sprintf("ackclaim=%v window=%v", applies, window), evWake: make(chan struct{}, 1),
		chans: map[uint16]*pchan{}, epochs: map[string]*pepoch{}, nextCh: 2,
		openOK: map[uint16]bool{}, closeOK: map[uint16]bool{}, cancelOK: map[string]bool{},
		stats: map[string]int{}}
	m.cur = &pchan{id: h.ch.ID, prefetch: 4, entries: map[uint64]*pentry{}, taken: map[uint64]bool{}}
	m.chans[m.cur.id] = m.cur
	m.mustRun = slices.Clone(propRequiredOps)
	if window {
		m.mustRun = append(m.mustRun, "gap")
	}
	m.rng.Shuffle(len(m.mustRun), func(i, j int) { m.mustRun[i], m.mustRun[j] = m.mustRun[j], m.mustRun[i] })
	go m.readFrames()

	m.lateFrom = steps * 6 / 10
	all := m.ops()
	for m.step = 0; m.step < steps; m.step++ {
		m.poll()
		m.letDeliver()
		m.exec(m.pick(all))
		time.Sleep(time.Duration(m.rng.Intn(150)) * time.Microsecond)
		if m.step%25 == 24 {
			m.quiesce()
		}
	}
	m.finish(all)
	for _, name := range propRequiredOps {
		if m.stats[name] == 0 {
			t.Errorf("operation %q never ran (seed %d, ackclaim=%v): its invariants were not exercised", name, seed, applies)
		}
	}
	if window && m.stats["gap"] == 0 {
		t.Errorf("operation \"gap\" never ran (seed %d): a forced leader loss was not exercised", seed)
	}
	if m.stats["reconsume"] == 0 {
		t.Errorf("no cancel or close was followed by a re-consume (seed %d)", seed)
	}
	if rt.firedCount() == 0 {
		t.Errorf("no session failure was injected (seed %d)", seed)
	}
	if window {
		rt.mu.Lock()
		losses, gaps := rt.losses, rt.gaps
		rt.mu.Unlock()
		if rt.maxWindow.Load() < 2 {
			t.Errorf("a session never had two commands in flight (seed %d)", seed)
		}
		if losses == 0 {
			t.Errorf("no leader loss was injected (seed %d)", seed)
		}
		if gaps == 0 {
			t.Errorf("no command was refused for a gap: the replay of a later command was not exercised (seed %d)", seed)
		}
		m.stats["window_max"] = int(rt.maxWindow.Load())
		m.stats["leader_loss"] = losses
		m.stats["gap_refusal"] = gaps
	}
	return m.stats
}

func settlePropertySeed() int64 {
	if v, err := strconv.ParseInt(os.Getenv("SETTLE_PROPERTY_SEED"), 10, 64); err == nil {
		return v
	}
	return 1
}

func TestSettleProperty(t *testing.T) {
	// One seed per mode keeps the test near 5 s under -race. In window mode
	// the gap operation forces a command refused for a gap, so its replay is
	// exercised whatever the seed draws.
	const steps, seeds = 800, 1
	base := settlePropertySeed()
	total := map[string]int{}
	for _, mode := range []struct{ applies, window bool }{{true, false}, {false, false}, {true, true}} {
		for i := range seeds {
			seed := base + int64(i)
			t.Run(fmt.Sprintf("ackclaim_%v/window_%v/seed_%d", mode.applies, mode.window, seed), func(t *testing.T) {
				for name, n := range runSettleProperty(t, seed, mode.applies, mode.window, steps) {
					total[name] += n
				}
			})
		}
	}
	t.Logf("operation counts over all runs: %v", total)
}
