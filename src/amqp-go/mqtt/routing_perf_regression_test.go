package mqtt

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

func TestSessionWriterBatchesQueuedWebSocketPublishesInOrder(t *testing.T) {
	server, reader := net.Pipe()
	defer reader.Close()
	if err := reader.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	const queued = 8
	session := &clientSession{
		conn: newWSConn(server, nil, DefaultMaxWSFrameSize), protocolLevel: ProtocolMQTT50,
		outbox: newPublishOutbox(queued), done: make(chan struct{}),
	}
	for i := range queued {
		if !session.outbox.push(&PublishPacket{Topic: "bench/topic", Payload: fmt.Appendf(nil, "%d", i)}) {
			t.Fatalf("packet %d did not fit", i)
		}
	}
	session.startWriter()
	defer func() {
		session.close()
		session.writerWg.Wait()
	}()
	_, opcode, data, err := readServerFrame(bufio.NewReader(reader))
	if err != nil || opcode != wsOpBinary {
		t.Fatalf("WebSocket frame opcode=%d: %v", opcode, err)
	}
	stream := bytes.NewReader(data)
	for i := range queued {
		decoded, err := ReadPacket(stream, ProtocolMQTT50, DefaultMaxPacketSize)
		if err != nil || string(decoded.(*PublishPacket).Payload) != fmt.Sprint(i) {
			t.Fatalf("packet %d: %v (%v)", i, decoded, err)
		}
	}
	if stream.Len() != 0 {
		t.Fatalf("frame contains %d extra bytes", stream.Len())
	}
}

func TestPublishCodecStreamAndSliceOwnership(t *testing.T) {
	for _, size := range []int{1, 124, 125, 1024, 4096, 65536} {
		payload := bytes.Repeat([]byte{byte(size | 1)}, size)
		wire, err := EncodePacket(&PublishPacket{Topic: "test", QoS: 1, PacketID: 7, Payload: payload}, ProtocolMQTT50)
		if err != nil {
			t.Fatal(err)
		}
		streamPacket, err := ReadPacket(bytes.NewReader(wire), ProtocolMQTT50, len(wire))
		if err != nil {
			t.Fatal(err)
		}
		slicePacket, consumed, err := DecodePacket(wire, ProtocolMQTT50, len(wire))
		if err != nil || consumed != len(wire) {
			t.Fatalf("DecodePacket consumed %d/%d bytes: %v", consumed, len(wire), err)
		}
		if _, err := ReadPacket(bytes.NewReader(wire[:len(wire)-1]), ProtocolMQTT50, len(wire)); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated payload of size %d: %v", size, err)
		}
		clear(wire)
		for _, packet := range []Packet{streamPacket, slicePacket} {
			if !bytes.Equal(packet.(*PublishPacket).Payload, payload) {
				t.Fatalf("decoded payload of size %d changed after input buffer reuse", size)
			}
		}
	}
}

func TestRouteLocalDeliversReadyRecipientsDuringSessionReplay(t *testing.T) {
	broker := NewServer(Config{})
	waiting := &clientSession{outbox: newPublishOutbox(1), ready: make(chan struct{}), done: make(chan struct{})}
	ready := &clientSession{outbox: newPublishOutbox(1), ready: make(chan struct{}), done: make(chan struct{})}
	ready.markReady()
	defer waiting.markReady()
	broker.clients["a-waiting"] = waiting
	broker.clients["z-ready"] = ready
	broker.trie.Subscribe("a-waiting", "bench/topic", SubscriptionOptions{QoS: 0})
	broker.trie.Subscribe("z-ready", "bench/topic", SubscriptionOptions{QoS: 0})
	result := make(chan int, 1)
	go func() {
		delivered, err := broker.routeLocalWithPublishBatch("bench/topic", []byte("message"), 0, &Properties{}, origin{}, true, nil, false, nil)
		if err != nil {
			t.Error(err)
		}
		result <- delivered
	}()
	if ready.outbox.pop(time.Second) == nil {
		t.Fatal("ready subscriber was blocked behind session replay")
	}
	if waiting.outbox.pop(0) != nil {
		t.Fatal("live traffic arrived before replay completed")
	}
	waiting.markReady()
	select {
	case delivered := <-result:
		if delivered != 2 {
			t.Fatalf("delivered = %d, want 2", delivered)
		}
	case <-time.After(time.Second):
		t.Fatal("route did not finish after replay")
	}
}
