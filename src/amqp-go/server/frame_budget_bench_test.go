package server

import (
	"testing"

	"github.com/maxpert/amqp-go/protocol"
)

// BenchmarkFrameBudgetAdmitRelease is the per-frame cost of the frame credit:
// one admit check and one release, as the reader and the processor pay for
// every frame. Brokers: a quorum-shaped cluster (a window of 16) and a lone
// process node (a window of 1), each read through publishWindowLimit.
func BenchmarkFrameBudgetAdmitRelease(b *testing.B) {
	fake := &windowFake{uncertainSubmitter: &uncertainSubmitter{}}
	for _, bc := range []struct {
		name   string
		broker UnifiedBroker
	}{
		{"quorum", NewClusterBroker(fake)},
		{"lone-process", NewClusterBroker(localWindowFake{fake})},
	} {
		b.Run(bc.name, func(b *testing.B) {
			srv := &Server{Broker: bc.broker}
			conn := protocol.NewConnection(nil)
			conn.MaxFrameSize = 131072
			cost := frameCost(&protocol.Frame{Size: 64 << 10})
			b.ReportAllocs()
			for b.Loop() {
				if srv.frameBudgetAllows(conn, cost) {
					conn.FrameQueueBytes.Add(cost)
				}
				srv.releaseFrameBudget(conn, cost)
				select {
				case <-conn.FrameBudgetWake:
				default:
				}
			}
		})
	}
}
