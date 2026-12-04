package mqtt

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/server"
)

// claimSettleCounter counts the claim and settlement commands queue sessions
// submit: the commits the drain costs besides the publishes.
type claimSettleCounter struct {
	*cluster.Node
	commands atomic.Int64
}

func (n *claimSettleCounter) Submit(ctx context.Context, key string, wire []byte) ([]byte, error) {
	// Claims and settlements are small; skip decoding publish bodies.
	if len(wire) < 4096 {
		if command, err := clusterqueue.DecodeCommand(wire); err == nil {
			switch command.Kind {
			case clusterqueue.ClaimBatch, clusterqueue.AckAndClaim, clusterqueue.AckMessage, clusterqueue.SettleBatch:
				n.commands.Add(1)
			}
		}
	}
	return n.Node.Submit(ctx, key, wire)
}

// BenchmarkClassicSessionDrain is one publisher feeding one QoS 1 subscriber
// through its session queue on a lone process-durability node, the
// single-node MQTT cells' path: every message is claimed from the queue and
// its PUBACK settled there. One op is one message end to end; commits/msg is
// the claim and settlement commands per message.
func BenchmarkClassicSessionDrain(b *testing.B) {
	for _, size := range []int{1 << 10, 64 << 10} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			var counter *claimSettleCounter
			h := startClusterMQTT(b, &cluster.Config{ProcessDurability: true}, func(node *cluster.Node) server.ClusterSubmitter {
				counter = &claimSettleCounter{Node: node}
				return counter
			})
			const topic = "bench/drain"
			expiry := uint32(60)
			sub, subReader := h.connect(b, "drain-sub", &Properties{SessionExpiryInterval: &expiry})
			h.subscribe(b, sub, subReader, "drain-sub", topic)
			pub, pubReader := h.dial(b, "drain-pub", 0)
			deadline := time.Now().Add(5 * time.Minute)
			if err := sub.SetDeadline(deadline); err != nil {
				b.Fatal(err)
			}
			if err := pub.SetDeadline(deadline); err != nil {
				b.Fatal(err)
			}
			payload := make([]byte, size)
			// permits bounds the publisher's unacknowledged PUBLISHes.
			permits := make(chan struct{}, DefaultPrefetch)
			pubErr := make(chan error, 1)
			go func() {
				for range b.N {
					packet, err := ReadPacket(pubReader, ProtocolMQTT50, DefaultMaxPacketSize)
					if err != nil {
						pubErr <- err
						return
					}
					if _, ok := packet.(*PubAckPacket); !ok {
						pubErr <- fmt.Errorf("publisher read %T", packet)
						return
					}
					<-permits
				}
				pubErr <- nil
			}()
			subErr := make(chan error, 1)
			go func() {
				for range b.N {
					packet, err := ReadPacket(subReader, ProtocolMQTT50, DefaultMaxPacketSize)
					if err != nil {
						subErr <- err
						return
					}
					publish, ok := packet.(*PublishPacket)
					if !ok {
						subErr <- fmt.Errorf("subscriber read %T", packet)
						return
					}
					if err := WritePacket(sub, &PubAckPacket{PacketID: publish.PacketID}, ProtocolMQTT50); err != nil {
						subErr <- err
						return
					}
				}
				subErr <- nil
			}()

			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			commands := counter.commands.Load()
			for i := range b.N {
				permits <- struct{}{}
				binary.BigEndian.PutUint32(payload, uint32(i))
				id := uint16(i%0xffff) + 1
				if err := WritePacket(pub, &PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: payload}, ProtocolMQTT50); err != nil {
					b.Fatal(err)
				}
			}
			if err := <-pubErr; err != nil {
				b.Fatal(err)
			}
			if err := <-subErr; err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
			b.ReportMetric(float64(counter.commands.Load()-commands)/float64(b.N), "commits/msg")
		})
	}
}
