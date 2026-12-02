package clusterqueue

import (
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// replicaPair applies one command stream to a reference replica and to a replica
// that is randomly captured and restored in the middle of the stream.
type replicaPair struct {
	t       *testing.T
	rng     *rand.Rand
	journal fakeJournal
	ref     *Machine
	cycled  *Machine
	cycles  int
	// fresh builds the machine a cycle sometimes restores into.
	fresh func() Machine
}

// detGateways are the gateway processes the determinism generators open
// sessions from; the zero one sends no body and names none.
var detGateways = []Gateway{{}, {Node: 1, Boot: 11}, {Node: 1, Boot: 12}, {Node: 2, Boot: 11}}

func openBody(g Gateway) []byte {
	if g == (Gateway{}) {
		return nil
	}
	return GatewayBody(g)
}

func newReplicaPair(t *testing.T, seed uint64) *replicaPair {
	return &replicaPair{t: t, rng: rand.New(rand.NewPCG(seed, seed+1)), ref: &Machine{}, cycled: &Machine{}, fresh: func() Machine { return Machine{} }}
}

func (p *replicaPair) apply(what string, step int, c QueueCommand) QueueResponse {
	p.t.Helper()
	wire, err := EncodeCommand(c)
	require.NoError(p.t, err)
	var source io.ReaderAt
	if c.Kind == PublishMessage && p.rng.IntN(5) != 0 {
		source = p.journal.source(wire)
	}
	want, err := p.ref.ApplyJournaled(wire, true, source)
	require.NoError(p.t, err)
	got, err := p.cycled.ApplyJournaled(wire, true, source)
	require.NoError(p.t, err)
	require.Equal(p.t, want, got, "%s at step %d", what, step)
	return mustDecode(p.t, want)
}

func (p *replicaPair) cycle(step int, compareState bool) {
	p.t.Helper()
	state, refs, err := p.cycled.CaptureRefSnapshot()()
	require.NoError(p.t, err)
	target := p.cycled
	if p.rng.IntN(3) == 0 {
		fresh := p.fresh()
		target = &fresh
	}
	require.NoError(p.t, target.RestoreRefs(state, refs, p.journal.retain), "cycle at step %d", step)
	p.cycled = target
	p.cycles++
	p.compare(step, compareState)
}

func (p *replicaPair) compare(step int, compareState bool) {
	p.t.Helper()
	list := p.apply("list", step, QueueCommand{Kind: ListQueues})
	for _, info := range list.Queues {
		p.apply("describe "+info.Name, step, QueueCommand{Kind: DescribeQueue, Queue: info.Name})
	}
	a, b := p.ref.state, p.cycled.state
	require.Equal(p.t, a.messages, b.messages, "step %d", step)
	require.Equal(p.t, a.bodies, b.bodies, "step %d", step)
	require.Equal(p.t, a.sessions, b.sessions, "step %d", step)
	require.True(p.t, maps.Equal(a.gateways, b.gateways), "gateway index differs at step %d", step)
	if !compareState {
		return
	}
	want, _, err := p.ref.CaptureRefSnapshot()()
	require.NoError(p.t, err)
	got, _, err := p.cycled.CaptureRefSnapshot()()
	require.NoError(p.t, err)
	require.Equal(p.t, want, got, "ref state bytes differ at step %d", step)
}

func (p *replicaPair) body() []byte {
	size := []int{1 + p.rng.IntN(100), 1 << 10, 33<<10 + p.rng.IntN(16<<10)}[p.rng.IntN(3)]
	body := make([]byte, size)
	for i := range body {
		body[i] = byte(p.rng.Uint32())
	}
	return body
}

func (p *replicaPair) step(i int, names []string) {
	name := names[p.rng.IntN(len(names))]
	q := p.ref.state.Queues[name]
	if q == nil {
		spec := QueueSpec{Durable: p.rng.IntN(2) == 0}
		if name == names[0] {
			spec = QueueSpec{Durable: true, DeadLetter: &DeadLetterPolicy{Exchange: "dlx", RoutingKey: "dead", HasRoutingKey: true}}
		}
		p.apply("declare", i, QueueCommand{Kind: DeclareQueue, Queue: name, QueueSpec: spec})
		return
	}
	var sessions []SessionID
	for id := range q.Sessions {
		sessions = append(sessions, id)
	}
	slices.Sort(sessions)
	if len(sessions) == 0 || p.rng.IntN(12) == 0 {
		if len(sessions) < 4 {
			p.apply("open", i, QueueCommand{Kind: OpenQueueSession, Queue: name, Incarnation: q.ID, Session: q.LastSession + 1,
				Owner: fmt.Sprintf("c%d", q.LastSession+1), Prefetch: uint32(1 + p.rng.IntN(6)), Consumer: true,
				AutoAssign: p.rng.IntN(3) == 0, Deadline: 100 + int64(p.rng.IntN(50)),
				Body: openBody(detGateways[p.rng.IntN(len(detGateways))])})
			return
		}
	}
	id := sessions[p.rng.IntN(len(sessions))]
	sess := q.Sessions[id]
	next := QueueCommand{Queue: name, Incarnation: q.ID, Session: id, Owner: sess.Owner, Sequence: sess.Sequence + 1}
	var attempts []AttemptID
	for attempt := range sess.Flights {
		attempts = append(attempts, attempt)
	}
	slices.Sort(attempts)
	switch op := p.rng.IntN(20); {
	case op < 7:
		p.apply("publish", i, QueueCommand{Kind: PublishMessage, Queue: name, Body: p.body()})
	case op < 11:
		next.Kind = ClaimMessage
		p.apply("claim", i, next)
	case op < 17 && len(attempts) > 0:
		next.Kind = []QueueCommandKind{AckMessage, RequeueMessage, DropMessage, ReturnMessage}[p.rng.IntN(4)]
		next.Attempt = attempts[p.rng.IntN(len(attempts))]
		if next.Kind == DropMessage {
			next.RejectedAt = 50
		}
		p.apply("settle", i, next)
	case op == 17:
		next.Kind = ReleaseQueueSession
		if len(attempts) > 0 {
			// A delivered cursor among the flights: some return flagged, some not.
			next.Attempt = attempts[p.rng.IntN(len(attempts))]
		}
		p.apply("release", i, next)
	case op == 18 && p.rng.IntN(2) == 0:
		p.apply("expire", i, QueueCommand{Kind: ExpireSessions, Deadline: 100 + int64(p.rng.IntN(60))})
	case op == 18:
		p.apply("gateway down", i, QueueCommand{Kind: GatewayDown, NowUnixNS: 100 + int64(p.rng.IntN(60)),
			Body: GatewayBody(detGateways[1+p.rng.IntN(len(detGateways)-1)])})
	case op == 19 && sess.Consumer && p.rng.IntN(2) == 0:
		// basic.cancel: the channel keeps a random subset of the flights.
		var kept []AttemptID
		for _, attempt := range attempts {
			if p.rng.IntN(2) == 0 {
				kept = append(kept, attempt)
			}
		}
		// The kept flights fold into a stopped session of the queue when
		// there is one, as a second cancel on the same channel does.
		var target SessionID
		var targetOwner string
		for _, other := range sessions {
			if t := q.Sessions[other]; other != id && !t.Consumer && t.Gateway == sess.Gateway {
				target, targetOwner = other, t.Owner
				break
			}
		}
		next.Kind, next.Body = StopConsuming, StopConsumingBody(target, targetOwner, kept)
		p.apply("stop", i, next)
	default:
		if p.rng.IntN(8) == 0 {
			p.apply("purge", i, QueueCommand{Kind: PurgeQueue, Queue: name, Incarnation: q.ID})
		} else {
			p.apply("describe", i, QueueCommand{Kind: DescribeQueue, Queue: name})
		}
	}
}

func runDeterminism(t *testing.T, p *replicaPair) {
	names := []string{"dl", "work", "scratch"}
	for i := range 500 {
		p.step(i, names)
		if p.rng.IntN(20) == 0 {
			p.cycle(i, true)
		}
	}
	p.cycle(500, true)
	require.NotZero(t, p.cycles)
	require.NotEmpty(t, p.ref.state.Queues)
	// Leases never leak across cycles: the cycled replica holds one per distinct live span.
	live := 0
	for _, lease := range p.cycled.state.spanLeases {
		require.Positive(t, lease.refs)
		live++
	}
	require.LessOrEqual(t, live, p.journal.retained)
}

func TestRefSnapshotDeterminismProperty(t *testing.T) {
	for seed := uint64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) { runDeterminism(t, newReplicaPair(t, seed)) })
	}
}

// The default machine admits assignment sessions. Replicas that apply the same
// stream, one of them through snapshots, must agree.
func TestPushAssignmentDeterminismProperty(t *testing.T) {
	for seed := uint64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			p := newReplicaPair(t, seed)
			runDeterminism(t, p)
			assigned := false
			for _, q := range p.ref.state.Queues {
				assigned = assigned || q.LastAssignedSession != 0
			}
			require.True(t, assigned, "the stream must assign to a registered consumer")
		})
	}
}
