package clusterqueue

import (
	"fmt"
	"io"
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

func newReplicaPair(t *testing.T, seed uint64) *replicaPair {
	a, b := NewAssignmentMachine(), NewAssignmentMachine()
	return &replicaPair{t: t, rng: rand.New(rand.NewPCG(seed, seed+1)), ref: &a, cycled: &b, fresh: NewAssignmentMachine}
}

// newPushReplicaPair uses default machines, which take assignment sessions
// only from machine version 6.
func newPushReplicaPair(t *testing.T, seed uint64) *replicaPair {
	p := newReplicaPair(t, seed)
	p.ref, p.cycled, p.fresh = &Machine{}, &Machine{}, func() Machine { return Machine{} }
	return p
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
	state, refs, legacy, err := p.cycled.CaptureRefSnapshot()()
	require.NoError(p.t, err)
	require.Equal(p.t, p.cycled.MachineVersion() == 0, legacy)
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
	if !compareState {
		return
	}
	want, _, _, err := p.ref.CaptureRefSnapshot()()
	require.NoError(p.t, err)
	got, _, _, err := p.cycled.CaptureRefSnapshot()()
	require.NoError(p.t, err)
	require.Equal(p.t, want, got, "v3 state bytes differ at step %d", step)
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
				AutoAssign: p.rng.IntN(3) == 0, Deadline: 100 + int64(p.rng.IntN(50))})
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
		next.Kind = []QueueCommandKind{AckMessage, RequeueMessage, DropMessage}[p.rng.IntN(3)]
		next.Attempt = attempts[p.rng.IntN(len(attempts))]
		if next.Kind == DropMessage {
			next.RejectedAt = 50
		}
		p.apply("settle", i, next)
	case op == 17:
		next.Kind = ReleaseQueueSession
		p.apply("release", i, next)
	case op == 18:
		p.apply("expire", i, QueueCommand{Kind: ExpireSessions, Deadline: 100 + int64(p.rng.IntN(60))})
	default:
		if p.rng.IntN(8) == 0 {
			p.apply("purge", i, QueueCommand{Kind: PurgeQueue, Queue: name, Incarnation: q.ID})
		} else {
			p.apply("describe", i, QueueCommand{Kind: DescribeQueue, Queue: name})
		}
	}
}

func runDeterminism(t *testing.T, seed uint64, upgradeAt int) {
	runDeterminismTo(t, newReplicaPair(t, seed), upgradeAt, MachineVersionIndexed)
}

func runDeterminismTo(t *testing.T, p *replicaPair, upgradeAt int, version uint8) {
	names := []string{"dl", "work", "scratch"}
	for i := range 500 {
		if i == upgradeAt {
			data, err := EncodeUpgradeMachine(version)
			require.NoError(t, err)
			for _, m := range []*Machine{p.ref, p.cycled} {
				require.NoError(t, mustDecode(t, m.Apply(data)).Err())
			}
		}
		p.step(i, names)
		if p.rng.IntN(20) == 0 {
			// Restoring a v2 snapshot drops refs, so state bytes only match from the start at version 1.
			p.cycle(i, upgradeAt == 0)
		}
	}
	p.cycle(500, upgradeAt == 0)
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
		t.Run(fmt.Sprintf("indexed-seed%d", seed), func(t *testing.T) { runDeterminism(t, seed, 0) })
		t.Run(fmt.Sprintf("upgrade-mid-stream-seed%d", seed), func(t *testing.T) { runDeterminism(t, seed, 250) })
	}
}

// Version 6 admits assignment sessions on the default machine. Replicas that
// apply the same stream, one of them through snapshots, must agree, whether the
// shard starts at version 6 or reaches it with a stream already running.
func TestPushAssignmentDeterminismProperty(t *testing.T) {
	for seed := uint64(1); seed <= 6; seed++ {
		for _, upgradeAt := range []int{0, 250} {
			t.Run(fmt.Sprintf("v6-at-%d-seed%d", upgradeAt, seed), func(t *testing.T) {
				p := newPushReplicaPair(t, seed)
				runDeterminismTo(t, p, upgradeAt, MachineVersionPushAssignments)
				assigned := false
				for _, q := range p.ref.state.Queues {
					assigned = assigned || q.LastAssignedSession != 0
				}
				require.True(t, assigned, "the stream must assign to a registered consumer")
			})
		}
	}
}
