package clusterqueue

import (
	"fmt"
	"testing"
)

// BenchmarkGatewayDownMiss is what every group that holds no session of a dead
// gateway pays: a full machine (4,096 queues, 8,192 sessions), none of them
// the gateway's. Target (nodedown-arch section 8): under 100 ns, 0 allocs.
func BenchmarkGatewayDownMiss(b *testing.B) {
	m := &Machine{}
	for i := range maxQueues {
		name := fmt.Sprintf("q%04d", i)
		declared := mustApplyB(b, m, QueueCommand{Kind: DeclareQueue, Queue: name})
		for s := range SessionID(maxSessions / maxQueues) {
			mustApplyB(b, m, QueueCommand{Kind: OpenQueueSession, Queue: name, Incarnation: declared.Queue.Incarnation,
				Session: s + 1, Owner: "o", Deadline: 100, Body: GatewayBody(Gateway{Node: 1, Boot: 1})})
		}
	}
	wire, err := EncodeCommand(QueueCommand{Kind: GatewayDown, Body: GatewayBody(Gateway{Node: 2, Boot: 1}), NowUnixNS: 1})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := m.ApplyCommitted(wire, false); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkGatewayDownRelease releases 128 push sessions of 10 flights each,
// by GatewayDown and by the ExpireSessions that covers exactly them. Target:
// GatewayDown within 1.2x of expiry (it is the same code).
func BenchmarkGatewayDownRelease(b *testing.B) {
	gateway := Gateway{Node: 1, Boot: 1}
	for _, kind := range []QueueCommandKind{GatewayDown, ExpireSessions} {
		b.Run(fmt.Sprint(kind), func(b *testing.B) {
			down := QueueCommand{Kind: GatewayDown, Body: GatewayBody(gateway), NowUnixNS: 60}
			if kind == ExpireSessions {
				down = QueueCommand{Kind: ExpireSessions, Deadline: 60}
			}
			wire, err := EncodeCommand(down)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				m := &Machine{}
				declared := mustApplyB(b, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
				for s := range SessionID(maxExpiryBatch) {
					mustApplyB(b, m, QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation,
						Session: s + 1, Owner: "o", Prefetch: 10, Consumer: true, AutoAssign: true, Deadline: 50,
						Body: GatewayBody(gateway)})
				}
				for range 10 * maxExpiryBatch {
					mustApplyB(b, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte{'m'}})
				}
				b.StartTimer()
				reply, err := DecodeResponse(m.Apply(wire))
				if err != nil || reply.Count != maxExpiryBatch {
					b.Fatalf("released %d: %v", reply.Count, err)
				}
			}
		})
	}
}

// BenchmarkOpenSessionWithGateway: the gateway body adds no allocation to an
// open.
func BenchmarkOpenSessionWithGateway(b *testing.B) {
	for _, named := range []bool{false, true} {
		b.Run(fmt.Sprintf("gateway=%v", named), func(b *testing.B) {
			m := &Machine{}
			declared := mustApplyB(b, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
			open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation,
				Owner: "o", Deadline: 100}
			if named {
				open.Body = GatewayBody(Gateway{Node: 1, Boot: 1})
			}
			release := QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation,
				Owner: "o"}
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				open.Session++
				release.Session = open.Session
				openWire, _ := EncodeCommand(open)
				releaseWire, _ := EncodeCommand(release)
				b.StartTimer()
				if _, err := m.ApplyCommitted(openWire, false); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				if _, err := m.ApplyCommitted(releaseWire, false); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}

func mustApplyB(b *testing.B, m *Machine, c QueueCommand) QueueResponse {
	b.Helper()
	wire, err := EncodeCommand(c)
	if err != nil {
		b.Fatal(err)
	}
	r, err := DecodeResponse(m.Apply(wire))
	if err != nil || r.Err() != nil {
		b.Fatalf("%v: %v %v", c.Kind, err, r.Err())
	}
	return r
}
