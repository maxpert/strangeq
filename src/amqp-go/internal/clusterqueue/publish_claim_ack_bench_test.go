package clusterqueue

import (
	"fmt"
	"testing"
)

// BenchmarkPublishClaimAckNoBorrow is publish, claim and ack of one plain
// message through Machine.Apply, the path every non-borrowed message takes. It
// uses only API that exists without borrowing, so the same file runs on the
// commit before borrowing was added.
func BenchmarkPublishClaimAckNoBorrow(b *testing.B) {
	const queue = "/publish-claim-ack-bench"
	apply := func(b *testing.B, m *Machine, c QueueCommand) QueueResponse {
		b.Helper()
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
	for _, size := range []int{1 << 10, 64 << 10} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			m := &Machine{}
			incarnation := apply(b, m, QueueCommand{Kind: DeclareQueue, Queue: queue}).Queue.Incarnation
			session := QueueCommand{
				Kind: OpenQueueSession, Queue: queue, Incarnation: incarnation, Session: 1,
				Owner: "bench", Prefetch: 1, Consumer: true, Deadline: 1 << 40,
			}
			apply(b, m, session)
			body := make([]byte, size)
			for i := range body {
				body[i] = byte(i)
			}
			publish := QueueCommand{Kind: PublishMessage, Queue: queue, Incarnation: incarnation, Body: body}
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				apply(b, m, publish)
				session.Kind, session.Sequence = ClaimMessage, uint64(2*i+1)
				claimed := apply(b, m, session)
				if len(claimed.Result.Delivery.Body) != size {
					b.Fatalf("claimed %d bytes, want %d", len(claimed.Result.Delivery.Body), size)
				}
				session.Kind, session.Sequence, session.Attempt = AckMessage, uint64(2*i+2), claimed.Result.Delivery.Attempt
				apply(b, m, session)
			}
		})
	}
}
