package clusterqueue

import (
	"testing"
)

// BenchmarkNackRequeueDeepQueue is a basic.nack with requeue on a queue
// 100k deep. head: claim the head message, then requeue it, which puts it
// back at the head. middle: requeue a message whose place is the middle of
// the queue; it is taken back out, untimed, before the next one. consumers:
// the realistic worst case, 8 consumers with prefetch 16 on the queue, each
// nacking its oldest in-flight message in turn and then claiming again, so
// the requeues land among each other's near the head. It uses only
// API and state that exist before ordered requeue, so the same file runs on
// the commit before it.
func BenchmarkNackRequeueDeepQueue(b *testing.B) {
	const queue = "/nack-requeue-bench"
	const depth = 100_000
	apply := func(b *testing.B, m *Machine, c QueueCommand) QueueResponse {
		wire, err := EncodeCommand(c)
		if err != nil {
			b.Fatal(err)
		}
		resp, err := DecodeResponse(m.Apply(wire))
		if err != nil {
			b.Fatal(err)
		}
		if err := resp.Err(); err != nil {
			b.Fatal(err)
		}
		return resp
	}
	setup := func(b *testing.B, prefetch uint32) (*Machine, QueueCommand) {
		m := &Machine{}
		incarnation := apply(b, m, QueueCommand{Kind: DeclareQueue, Queue: queue}).Queue.Incarnation
		body := make([]byte, 1<<10)
		for range depth {
			apply(b, m, QueueCommand{Kind: PublishMessage, Queue: queue, Body: body})
		}
		session := QueueCommand{Queue: queue, Incarnation: incarnation, Session: 1, Owner: "bench"}
		open := session
		open.Kind, open.Prefetch, open.Deadline = OpenQueueSession, prefetch, 1<<40
		apply(b, m, open)
		return m, session
	}

	b.Run("head", func(b *testing.B) {
		m, session := setup(b, 1)
		seq := uint64(0)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			claim := session
			seq++
			claim.Kind, claim.Sequence = ClaimMessage, seq
			attempt := apply(b, m, claim).Result.Delivery.Attempt
			requeue := session
			seq++
			requeue.Kind, requeue.Sequence, requeue.Attempt = RequeueMessage, seq, attempt
			apply(b, m, requeue)
		}
	})

	b.Run("consumers", func(b *testing.B) {
		const consumers, prefetch = 8, 16
		m, _ := setup(b, 1)
		var incarnation QueueID
		for _, q := range m.state.Queues {
			incarnation = q.ID
		}
		sessions := make([]QueueCommand, consumers)
		inFlight := make([][]AttemptID, consumers)
		seqs := make([]uint64, consumers)
		claim := func(k int) {
			c := sessions[k]
			seqs[k]++
			c.Kind, c.Sequence = ClaimMessage, seqs[k]
			inFlight[k] = append(inFlight[k], apply(b, m, c).Result.Delivery.Attempt)
		}
		for k := range consumers {
			sessions[k] = QueueCommand{Queue: queue, Incarnation: incarnation, Session: SessionID(k + 2), Owner: "consumer"}
			open := sessions[k]
			open.Kind, open.Prefetch, open.Consumer, open.Deadline = OpenQueueSession, prefetch, true, 1<<40
			apply(b, m, open)
			for range prefetch {
				claim(k)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := i % consumers
			nack := sessions[k]
			seqs[k]++
			nack.Kind, nack.Sequence, nack.Attempt = RequeueMessage, seqs[k], inFlight[k][0]
			apply(b, m, nack)
			inFlight[k] = inFlight[k][1:]
			claim(k)
		}
	})

	b.Run("middle", func(b *testing.B) {
		m, session := setup(b, depth)
		seq := uint64(0)
		for range depth {
			claim := session
			seq++
			claim.Kind, claim.Sequence = ClaimMessage, seq
			apply(b, m, claim)
		}
		q := m.state.Queues[queue]
		sess := q.Sessions[1]
		const middle = AttemptID(depth / 2)
		for attempt := AttemptID(1); attempt <= depth; attempt++ {
			if attempt == middle {
				continue
			}
			requeue := session
			seq++
			requeue.Kind, requeue.Sequence, requeue.Attempt = RequeueMessage, seq, attempt
			apply(b, m, requeue)
		}
		held := sess.Flights[middle]
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			requeue := session
			seq++
			requeue.Kind, requeue.Sequence, requeue.Attempt = RequeueMessage, seq, middle
			apply(b, m, requeue)

			b.StopTimer()
			for i := range q.Ready {
				if q.Ready[i].ID == held.ID {
					q.readyBytes -= uint64(q.Ready[i].logicalBodySize())
					q.Ready = append(q.Ready[:i], q.Ready[i+1:]...)
					break
				}
			}
			if sess.Flights == nil {
				sess.Flights = make(map[AttemptID]messageState, 1)
			}
			sess.Flights[middle] = held
			q.unacked++
			b.StartTimer()
		}
	})
}
