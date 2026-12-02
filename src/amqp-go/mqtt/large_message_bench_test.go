package mqtt

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"sort"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/server"
)

// Per-lever benchmarks for the MQTT 64 KiB path (rca-large levers 4 and 7).
// B/op is the fresh heap per message; bytes beyond one body per stage are
// user-space copies.

const largeBenchPayload = 64 << 10

// Ingest: one 64 KiB QoS 1 PUBLISH read from a buffered socket reader.
func BenchmarkMQTTIngestRead64KiB(b *testing.B) {
	wire, err := EncodePacket(&PublishPacket{Topic: "bench/large", QoS: 1, PacketID: 1, Payload: make([]byte, largeBenchPayload)}, ProtocolMQTT50)
	if err != nil {
		b.Fatal(err)
	}
	src := bytes.NewReader(nil)
	reader := bufio.NewReaderSize(src, 8<<10)
	b.SetBytes(int64(len(wire)))
	b.ReportAllocs()
	for b.Loop() {
		src.Reset(wire)
		reader.Reset(src)
		if _, err := ReadPacket(reader, ProtocolMQTT50, DefaultMaxPacketSize); err != nil {
			b.Fatal(err)
		}
	}
}

// Egress: one 64 KiB QoS 1 PUBLISH through the session writer to a TCP peer.
func BenchmarkMQTTEgressWrite64KiB(b *testing.B) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	conn := <-accepted
	defer conn.Close()
	packet := &PublishPacket{Topic: "bench/large", QoS: 1, PacketID: 1, Payload: make([]byte, largeBenchPayload)}
	head, err := encodePublishPacket(packet, ProtocolMQTT50, false)
	if err != nil {
		b.Fatal(err)
	}
	size := len(head) + largeBenchPayload
	sess := &clientSession{conn: conn, vectored: isTCP(conn), protocolLevel: ProtocolMQTT50, outbox: newPublishOutbox(1), done: make(chan struct{})}
	sess.startWriter()
	defer func() { close(sess.done); sess.writerWg.Wait() }()
	sink := make([]byte, size)
	b.SetBytes(int64(size))
	b.ReportAllocs()
	for b.Loop() {
		sess.outbox.push(packet)
		if _, err := io.ReadFull(client, sink); err != nil {
			b.Fatal(err)
		}
	}
}

// Isolated publish: the admission-to-commit latency of one durable MQTT
// session-queue publish on an idle process-durability node. The reported
// p50-ns is the median of the iterations.
func BenchmarkMQTTIsolatedDurablePublish(b *testing.B) {
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: b.TempDir(), Shards: 1, ProcessDurability: true,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	if err != nil {
		b.Fatal(err)
	}
	defer node.Close()
	store := NewClusterQueueStore(server.NewClusterBroker(node))
	const queue = "\x00mqtt.bench-isolated"
	if err := store.EnsureQueue(b.Context(), queue, nil); err != nil {
		b.Fatal(err)
	}
	msg := OfflineMessage{Topic: "bench/isolated", QoS: 1, Payload: make([]byte, 1024)}
	samples := make([]time.Duration, 0, 4096)
	for b.Loop() {
		start := time.Now()
		if err := store.Enqueue(b.Context(), queue, msg, 0); err != nil {
			b.Fatal(err)
		}
		samples = append(samples, time.Since(start))
		// The benchmark measures an idle queue: let the worker exit.
		for store.publishBusy(queue) {
			time.Sleep(20 * time.Microsecond)
		}
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	b.ReportMetric(float64(samples[len(samples)/2].Nanoseconds()), "p50-ns")
}

func (s *ClusterQueueStore) publishBusy(queue string) bool {
	s.publishMu.Lock()
	defer s.publishMu.Unlock()
	return s.publish[queue] != nil
}
