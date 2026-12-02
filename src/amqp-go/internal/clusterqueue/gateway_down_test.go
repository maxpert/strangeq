package clusterqueue

import (
	"encoding/hex"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// Gateway processes of the tests: two boots of node 1, and node 2.
var (
	gwNode1Boot1 = Gateway{Node: 1, Boot: 11}
	gwNode1Boot2 = Gateway{Node: 1, Boot: 12}
	gwNode2Boot1 = Gateway{Node: 2, Boot: 11}
	gwNode2Boot2 = Gateway{Node: 2, Boot: 12}
)

// gwHarness drives one queue through one machine.
type gwHarness struct {
	t   *testing.T
	m   *Machine
	inc QueueID
}

func newGWHarness(t *testing.T, spec QueueSpec) *gwHarness {
	t.Helper()
	h := &gwHarness{t: t, m: &Machine{}}
	declared := apply(t, h.m, QueueCommand{Kind: DeclareQueue, Queue: queueName, QueueSpec: spec})
	require.NoError(t, declared.Err())
	h.inc = declared.Queue.Incarnation
	return h
}

func (h *gwHarness) q() *queueState { return h.m.state.Queues[queueName] }

// open opens the queue's next session from gateway g (zero: no body).
func (h *gwHarness) open(g Gateway, prefetch uint32, consumer, push bool, deadline int64) QueueCommand {
	h.t.Helper()
	c := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: h.inc, Session: h.q().LastSession + 1,
		Owner: "o" + hex.EncodeToString([]byte{byte(h.q().LastSession + 1)}), Prefetch: prefetch, Consumer: consumer,
		AutoAssign: push, Deadline: deadline}
	if g != (Gateway{}) {
		c.Body = GatewayBody(g)
	}
	require.NoError(h.t, apply(h.t, h.m, c).Err())
	return c
}

func (h *gwHarness) publish(n int) {
	h.t.Helper()
	for range n {
		require.NoError(h.t, apply(h.t, h.m, QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: h.inc,
			Body: []byte{'m'}}).Err())
	}
}

func gatewayDown(t *testing.T, m *Machine, g Gateway, now int64) uint64 {
	t.Helper()
	r := apply(t, m, QueueCommand{Kind: GatewayDown, Body: GatewayBody(g), NowUnixNS: now})
	require.NoError(t, r.Err())
	return r.Count
}

type readyEntry struct {
	ID          MessageID
	Redelivered bool
}

func readyOf(q *queueState) []readyEntry {
	out := make([]readyEntry, 0, len(q.Ready))
	for _, m := range q.Ready {
		out = append(out, readyEntry{m.ID, m.Redelivered})
	}
	return out
}

func flightIDs(sess *sessionState) []MessageID {
	var ids []MessageID
	for _, attempt := range slices.Sorted(maps.Keys(sess.Flights)) {
		ids = append(ids, sess.Flights[attempt].ID)
	}
	return ids
}

func cloneSession(s *sessionState) sessionState {
	c := *s
	c.Flights = maps.Clone(s.Flights)
	c.Ring = slices.Clone(s.Ring)
	return c
}

// A GatewayDown releases every session of exactly that process, of every
// kind, with every flight flagged and back in message order ahead of the
// backlog; sessions of another boot of the same node, or of another node, are
// untouched. The freed messages are assigned at once.
func TestGatewayDownReleasesOnlyThatProcess(t *testing.T) {
	h := newGWHarness(t, QueueSpec{})
	a := h.open(gwNode1Boot1, 3, true, true, 100)  // 1: push
	h.publish(3)                                   // m1..m3 -> A
	h.open(gwNode1Boot2, 2, true, true, 100)       // 2: push, B
	h.publish(2)                                   // m4, m5 -> B, full
	c := h.open(gwNode2Boot1, 1, true, false, 100) // 3: pull, C
	h.publish(1)                                   // m6
	c.Kind, c.Sequence, c.Body = ClaimMessage, 1, nil
	require.EqualValues(t, 6, apply(t, h.m, c).Result.Delivery.MessageID)
	d := h.open(gwNode1Boot1, 2, true, true, 100) // 4: push, D, A's channel
	h.publish(2)                                  // m7, m8 -> D
	stop := QueueCommand{Kind: StopConsuming, Queue: queueName, Incarnation: h.inc, Session: d.Session, Owner: d.Owner,
		Sequence: 1, Body: StopConsumingBody(0, "", slices.Sorted(maps.Keys(h.q().Sessions[4].Flights)))}
	require.NoError(t, apply(t, h.m, stop).Err())
	h.publish(2)                             // m9, m10: ready
	h.open(gwNode2Boot2, 3, true, true, 100) // 5: push, E, takes m9, m10 and has one credit left
	require.Equal(t, []MessageID{1, 2, 3}, flightIDs(h.q().Sessions[a.Session]))
	require.Equal(t, []MessageID{7, 8}, flightIDs(h.q().Sessions[4]))
	require.Equal(t, []MessageID{9, 10}, flightIDs(h.q().Sessions[5]))
	require.Empty(t, h.q().Ready)
	b, cBefore := cloneSession(h.q().Sessions[2]), cloneSession(h.q().Sessions[3])

	require.EqualValues(t, 2, gatewayDown(t, h.m, gwNode1Boot1, 200))

	q := h.q()
	require.NotContains(t, q.Sessions, SessionID(1))
	require.NotContains(t, q.Sessions, SessionID(4))
	require.Equal(t, b, cloneSession(q.Sessions[2]), "another boot of the same node is untouched")
	require.Equal(t, cBefore, cloneSession(q.Sessions[3]), "another node is untouched")
	// E's spare credit took the lowest returned message, flagged.
	require.Equal(t, []MessageID{9, 10, 1}, flightIDs(q.Sessions[5]), "by attempt")
	require.True(t, q.Sessions[5].Flights[q.Sessions[5].AssignedThrough].Redelivered, "m1 goes back flagged")
	require.Equal(t, []readyEntry{{2, true}, {3, true}, {7, true}, {8, true}}, readyOf(q))
	info := apply(t, h.m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Queue
	require.EqualValues(t, 3, info.Consumers, "B, C and E")
	require.EqualValues(t, 6, info.Unacknowledged, "B 2, C 1, E 3")
	require.Equal(t, []Gateway{gwNode1Boot2, gwNode2Boot1, gwNode2Boot2}, h.m.Gateways(nil))

	// B settles one and receives the lowest returned message.
	settle := QueueCommand{Kind: AckMessage, Queue: queueName, Incarnation: h.inc, Session: 2, Owner: b.Owner,
		Sequence: 1, Attempt: slices.Min(slices.Collect(maps.Keys(b.Flights)))}
	require.NoError(t, apply(t, h.m, settle).Err())
	require.Equal(t, []MessageID{5, 2}, flightIDs(h.q().Sessions[2]))

	// The same command again is a no-op.
	state := mustSnapshot(t, h.m)
	require.Zero(t, gatewayDown(t, h.m, gwNode1Boot1, 300))
	require.Equal(t, state, mustSnapshot(t, h.m))
}

// GatewayDown is the lease expiring early for those sessions: the same state
// as an ExpireSessions whose cutoff covers exactly them, except that it is no
// dedupe tick.
func TestGatewayDownEqualsExpiryOfThoseSessions(t *testing.T) {
	build := func() *gwHarness {
		h := newGWHarness(t, QueueSpec{})
		h.open(gwNode1Boot1, 3, true, true, 50)
		h.open(gwNode2Boot1, 2, true, true, 100)
		h.publish(7)
		pull := h.open(gwNode1Boot1, 2, true, false, 50)
		pull.Kind, pull.Sequence, pull.Body = ClaimMessage, 1, nil
		require.NoError(t, apply(t, h.m, pull).Err())
		h.open(gwNode2Boot1, 1, false, false, 100)
		return h
	}
	down, expired := build(), build()
	tick := down.m.state.DedupTick
	require.EqualValues(t, 2, gatewayDown(t, down.m, gwNode1Boot1, 60))
	require.Equal(t, tick, down.m.state.DedupTick, "GatewayDown is not a dedupe tick")
	r := apply(t, expired.m, QueueCommand{Kind: ExpireSessions, Deadline: 60})
	require.EqualValues(t, 2, r.Count)
	require.Equal(t, tick+1, expired.m.state.DedupTick)
	expired.m.state.DedupTick = tick
	require.Equal(t, mustSnapshot(t, expired.m), mustSnapshot(t, down.m))
	require.Equal(t, readyOf(expired.q()), readyOf(down.q()))
}

func TestGatewayDownFreesTheQueue(t *testing.T) {
	t.Run("exclusive consumer", func(t *testing.T) {
		h := newGWHarness(t, QueueSpec{})
		open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: h.inc, Session: 1, Owner: "x",
			Prefetch: 1, Consumer: true, Exclusive: true, Deadline: 100, Body: GatewayBody(gwNode1Boot1)}
		require.NoError(t, apply(t, h.m, open).Err())
		open.Session, open.Owner, open.Body = 2, "y", GatewayBody(gwNode2Boot1)
		require.ErrorIs(t, apply(t, h.m, open).Err(), ErrResourceLocked)
		require.EqualValues(t, 1, gatewayDown(t, h.m, gwNode1Boot1, 10))
		require.NoError(t, apply(t, h.m, open).Err())
	})
	t.Run("auto-delete", func(t *testing.T) {
		h := newGWHarness(t, QueueSpec{AutoDelete: true})
		h.open(gwNode1Boot1, 1, true, true, 100)
		h.publish(1)
		require.EqualValues(t, 1, gatewayDown(t, h.m, gwNode1Boot1, 10))
		require.ErrorIs(t, apply(t, h.m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Err(), ErrQueueNotFound)
	})
	t.Run("expired message is dead-lettered, not reassigned", func(t *testing.T) {
		h := newGWHarness(t, QueueSpec{Durable: true, Policy: &QueuePolicySpec{MessageTTLMS: 10},
			DeadLetter: &DeadLetterPolicy{Exchange: "dlx", RoutingKey: "dead", HasRoutingKey: true}})
		h.open(gwNode1Boot1, 1, true, true, 100)
		require.NoError(t, apply(t, h.m, QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: h.inc,
			Body: []byte{'m'}, NowUnixNS: 1_000_000_000}).Err())
		require.Len(t, h.q().Sessions[1].Flights, 1)
		other := h.open(gwNode2Boot1, 5, true, true, 100)
		require.EqualValues(t, 1, gatewayDown(t, h.m, gwNode1Boot1, 2_000_000_000))
		require.Empty(t, h.q().Sessions[other.Session].Flights)
		require.Empty(t, h.q().Ready)
		require.Len(t, h.m.state.DeadLetters, 1)
	})
}

// One command releases at most maxExpiryBatch sessions, counted across queues,
// queue by queue in name order and by ID within a queue; the leader repeats.
func TestGatewayDownIsBounded(t *testing.T) {
	h := newGWHarness(t, QueueSpec{})
	for range 200 {
		h.open(gwNode1Boot1, 0, false, false, 100)
	}
	const other = "/other" // after queueName
	declared := apply(t, h.m, QueueCommand{Kind: DeclareQueue, Queue: other})
	require.NoError(t, declared.Err())
	for id := SessionID(1); id <= 101; id++ {
		g := gwNode1Boot1
		if id == 101 {
			g = gwNode2Boot1
		}
		require.NoError(t, apply(t, h.m, QueueCommand{Kind: OpenQueueSession, Queue: other,
			Incarnation: declared.Queue.Incarnation, Session: id, Owner: "o", Deadline: 100, Body: GatewayBody(g)}).Err())
	}
	sessions := func(name string) []SessionID { return slices.Sorted(maps.Keys(h.m.state.Queues[name].Sessions)) }
	span := func(from, to SessionID) []SessionID {
		var ids []SessionID
		for id := from; id <= to; id++ {
			ids = append(ids, id)
		}
		return ids
	}
	for i, step := range []struct {
		want          uint64
		first, second []SessionID
	}{
		{128, span(129, 200), span(1, 101)},
		{128, nil, span(57, 101)},
		{44, nil, span(101, 101)},
		{0, nil, span(101, 101)},
	} {
		listed := []Gateway{gwNode1Boot1, gwNode2Boot1}
		if step.want == 0 {
			listed = listed[1:]
		}
		require.Equal(t, listed, h.m.Gateways(nil), "before command %d", i)
		require.Equal(t, step.want, gatewayDown(t, h.m, gwNode1Boot1, 10), "command %d", i)
		require.Equal(t, step.first, sessions(queueName), "command %d", i)
		require.Equal(t, step.second, sessions(other), "command %d", i)
	}
	require.Equal(t, []Gateway{gwNode2Boot1}, h.m.Gateways(nil))
}

func TestOpenRecordsItsGateway(t *testing.T) {
	h := newGWHarness(t, QueueSpec{})
	open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: h.inc, Session: 1, Owner: "o",
		Prefetch: 1, Consumer: true, Deadline: 100, Body: GatewayBody(gwNode1Boot1)}
	wire, err := EncodeCommand(open)
	require.NoError(t, err)
	decoded, err := DecodeCommand(wire)
	require.NoError(t, err)
	require.Equal(t, GatewayBody(gwNode1Boot1), decoded.Body)
	require.NoError(t, apply(t, h.m, open).Err())
	require.Equal(t, gwNode1Boot1, h.q().Sessions[1].Gateway)
	require.NoError(t, apply(t, h.m, open).Err(), "a replay is the same open")
	other := open
	other.Body = GatewayBody(gwNode1Boot2)
	require.ErrorIs(t, apply(t, h.m, other).Err(), ErrSessionConflict)
	other.Body = nil
	require.ErrorIs(t, apply(t, h.m, other).Err(), ErrSessionConflict)

	h.open(Gateway{}, 1, true, false, 100)
	require.Equal(t, Gateway{}, h.q().Sessions[2].Gateway)
	require.Equal(t, []Gateway{gwNode1Boot1}, h.m.Gateways(nil), "no body names no gateway")
	for _, g := range []Gateway{gwNode1Boot1, gwNode1Boot2, gwNode2Boot1} {
		gatewayDown(t, h.m, g, 10)
	}
	require.Len(t, h.q().Sessions, 1)
	require.Contains(t, h.q().Sessions, SessionID(2), "only the lease ends a session without a gateway")
}

func TestGatewayDownCodec(t *testing.T) {
	c := QueueCommand{Kind: GatewayDown, Body: GatewayBody(Gateway{Node: 0x0102, Boot: 0x0a0b0c0d0e0f1011}), NowUnixNS: 1}
	wire, err := EncodeCommand(c)
	require.NoError(t, err)
	require.Equal(t, gatewayDownGolden, hex.EncodeToString(wire))
	decoded, err := DecodeCommand(wire)
	require.NoError(t, err)
	require.Equal(t, GatewayDown, decoded.Kind)
	require.Equal(t, c.Body, decoded.Body)
	require.EqualValues(t, 1, decoded.NowUnixNS)

	refused := map[string]QueueCommand{
		"node 0":     {Kind: GatewayDown, Body: GatewayBody(Gateway{Boot: 1}), NowUnixNS: 1},
		"boot 0":     {Kind: GatewayDown, Body: GatewayBody(Gateway{Node: 1}), NowUnixNS: 1},
		"short body": {Kind: GatewayDown, Body: GatewayBody(gwNode1Boot1)[:15], NowUnixNS: 1},
		"long body":  {Kind: GatewayDown, Body: append(GatewayBody(gwNode1Boot1), 0), NowUnixNS: 1},
		"no body":    {Kind: GatewayDown, NowUnixNS: 1},
		"queue name": {Kind: GatewayDown, Body: GatewayBody(gwNode1Boot1), NowUnixNS: 1, Queue: queueName},
		"no time":    {Kind: GatewayDown, Body: GatewayBody(gwNode1Boot1)},
		"a deadline": {Kind: GatewayDown, Body: GatewayBody(gwNode1Boot1), NowUnixNS: 1, Deadline: 1},
		"open with node 0": {Kind: OpenQueueSession, Queue: queueName, Incarnation: 1, Session: 1, Owner: "o", Deadline: 1,
			Body: GatewayBody(Gateway{Boot: 1})},
		"open with a short body": {Kind: OpenQueueSession, Queue: queueName, Incarnation: 1, Session: 1, Owner: "o",
			Deadline: 1, Body: GatewayBody(gwNode1Boot1)[:8]},
	}
	for name, c := range refused {
		_, err := EncodeCommand(c)
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
	// A forged frame of a refused shape is refused at apply too.
	forged := append([]byte(nil), wire...)
	forged = forged[:len(forged)-1]
	_, err = DecodeCommand(forged)
	require.Error(t, err)
}

// gatewayDownGolden pins the frame of GatewayDown{node 0x0102, boot
// 0x0a0b0c0d0e0f1011, NowUnixNS 1}.
const gatewayDownGolden = "052000000000040000001081a1570100000000000001020a0b0c0d0e0f1011"

// A restored replica holds the same gateways and applies a GatewayDown to the
// same state as the replica that applied the log.
func TestGatewayIdentitySurvivesSnapshot(t *testing.T) {
	h := newGWHarness(t, QueueSpec{})
	h.open(gwNode1Boot1, 3, true, true, 100)
	h.open(gwNode2Boot1, 3, true, true, 100)
	h.open(Gateway{}, 1, true, false, 100)
	h.publish(8)
	state, refs := capture(t, h.m)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, nil))
	require.Equal(t, h.m.Gateways(nil), restored.Gateways(nil))
	require.Equal(t, h.m.state.gateways, restored.state.gateways)
	require.EqualValues(t, 1, gatewayDown(t, h.m, gwNode1Boot1, 10))
	require.EqualValues(t, 1, gatewayDown(t, restored, gwNode1Boot1, 10))
	require.Equal(t, mustSnapshot(t, h.m), mustSnapshot(t, restored))
	require.Equal(t, h.m.Gateways(nil), restored.Gateways(nil))
}

// After GatewayDown nothing the old gateway still sends changes the queue.
func TestLateCommandsOfAReleasedGatewayAreRefused(t *testing.T) {
	h := newGWHarness(t, QueueSpec{})
	push := h.open(gwNode1Boot1, 3, true, true, 100)
	h.publish(3)
	attempts := slices.Sorted(maps.Keys(h.q().Sessions[1].Flights))
	h.open(gwNode2Boot1, 3, true, true, 100)
	require.EqualValues(t, 1, gatewayDown(t, h.m, gwNode1Boot1, 10))
	state := mustSnapshot(t, h.m)
	base := QueueCommand{Queue: queueName, Incarnation: h.inc, Session: push.Session, Owner: push.Owner, Sequence: 1}
	late := map[string]QueueCommand{}
	c := base
	c.Kind, c.Attempts, c.Settlement = SettleBatch, attempts[:2], AckMessage
	late["settle batch"] = c
	c = base
	c.Kind, c.Attempt = ReturnMessage, attempts[0]
	late["return"] = c
	c = base
	c.Kind, c.Body = StopConsuming, StopConsumingBody(0, "", attempts)
	late["stop"] = c
	c = base
	c.Kind, c.Sequence, c.Deadline = RenewQueueSession, 0, 200
	late["renew"] = c
	for name, c := range late {
		require.ErrorIs(t, apply(t, h.m, c).Err(), ErrSessionClosed, name)
		require.Equal(t, state, mustSnapshot(t, h.m), name)
	}
	c = base
	c.Kind, c.Sequence, c.Attempt = ReleaseQueueSession, 0, attempts[2]
	require.NoError(t, apply(t, h.m, c).Err(), "a late release is not an error")
	require.Equal(t, state, mustSnapshot(t, h.m))
}

// The ledger: under random histories with GatewayDown among them, every
// message is in exactly one place, and a message GatewayDown returned is
// flagged ever after.
func TestGatewayDownLedger(t *testing.T) {
	gateways := []Gateway{{}, gwNode1Boot1, gwNode1Boot2, gwNode2Boot1}
	for seed := range uint64(8) {
		rng := rand.New(rand.NewPCG(seed, seed+7))
		h := newGWHarness(t, QueueSpec{})
		flagged := map[MessageID]bool{}
		downs := 0
		for i := range 600 {
			q := h.q()
			ids := slices.Sorted(maps.Keys(q.Sessions))
			switch op := rng.IntN(10); {
			case op < 3:
				h.publish(1)
			case op < 4 && len(ids) < 12:
				g := gateways[rng.IntN(len(gateways))]
				push := rng.IntN(2) == 0
				h.open(g, uint32(1+rng.IntN(4)), true, push, 100)
			case op < 6 && len(ids) > 0:
				id := ids[rng.IntN(len(ids))]
				sess := q.Sessions[id]
				attempts := slices.Sorted(maps.Keys(sess.Flights))
				c := QueueCommand{Queue: queueName, Incarnation: h.inc, Session: id, Owner: sess.Owner,
					Sequence: sess.Sequence + 1}
				if len(attempts) == 0 || !sess.AutoAssign && rng.IntN(2) == 0 {
					c.Kind = ClaimMessage
				} else {
					c.Kind = []QueueCommandKind{AckMessage, RequeueMessage, ReturnMessage}[rng.IntN(3)]
					c.Attempt = attempts[rng.IntN(len(attempts))]
				}
				apply(t, h.m, c)
			case op < 7 && len(ids) > 0:
				id := ids[rng.IntN(len(ids))]
				sess := q.Sessions[id]
				if sess.Consumer {
					var kept []AttemptID
					for _, attempt := range slices.Sorted(maps.Keys(sess.Flights)) {
						if rng.IntN(2) == 0 {
							kept = append(kept, attempt)
						}
					}
					apply(t, h.m, QueueCommand{Kind: StopConsuming, Queue: queueName, Incarnation: h.inc, Session: id,
						Owner: sess.Owner, Sequence: sess.Sequence + 1, Body: StopConsumingBody(0, "", kept)})
				}
			case op < 8:
				g := gateways[1+rng.IntN(len(gateways)-1)]
				for _, sess := range q.Sessions {
					if sess.Gateway == g {
						for _, m := range sess.Flights {
							flagged[m.ID] = true
						}
					}
				}
				if gatewayDown(t, h.m, g, int64(10+i)) != 0 {
					downs++
				}
			case op < 9 && len(ids) > 0:
				id := ids[rng.IntN(len(ids))]
				apply(t, h.m, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: h.inc, Session: id,
					Owner: q.Sessions[id].Owner})
			default:
				apply(t, h.m, QueueCommand{Kind: ExpireSessions, Deadline: 1})
			}
			q = h.q()
			seen := map[MessageID]int{}
			check := func(m messageState) {
				seen[m.ID]++
				if flagged[m.ID] {
					require.True(t, m.Redelivered, "seed %d step %d: message %d lost its flag", seed, i, m.ID)
				}
			}
			for _, m := range q.Ready {
				check(m)
			}
			for _, sess := range q.Sessions {
				for _, m := range sess.Flights {
					check(m)
				}
			}
			for id, n := range seen {
				require.Equal(t, 1, n, "seed %d step %d: message %d is in %d places", seed, i, id, n)
			}
			require.EqualValues(t, h.m.state.messages, len(seen), "seed %d step %d", seed, i)
		}
		require.NotZero(t, downs, "seed %d reached no GatewayDown that released", seed)
	}
}
