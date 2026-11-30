package mqtt_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/mqtt"
)

type failingBridgePublisher struct{}

func (failingBridgePublisher) PublishMQTT(string, []byte, uint8, bool) error {
	return errors.New("egress unavailable")
}

func TestBridgeFailureSurfacesToMQTTQoS1AndHTTP(t *testing.T) {
	srv := mqtt.NewServer(mqtt.Config{
		Address: "127.0.0.1:0", BridgePublisher: failingBridgePublisher{},
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	client := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
	defer client.conn.Close()
	if ack := client.connect("bridge-errors", "", "", nil); ack.ReasonCode != mqtt.ReasonSuccess {
		t.Fatalf("CONNACK reason = 0x%02x", ack.ReasonCode)
	}
	client.send(&mqtt.PublishPacket{Topic: "valid/topic", Payload: []byte("body"), QoS: 1, PacketID: 7})
	ack := client.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)
	if ack.ReasonCode != mqtt.ReasonUnspecifiedError {
		t.Fatalf("PUBACK reason = 0x%02x, want 0x%02x", ack.ReasonCode, mqtt.ReasonUnspecifiedError)
	}

	httpServer := mqtt.NewHTTPServer(mqtt.HTTPConfig{Address: "127.0.0.1:0", Server: srv})
	if err := httpServer.Start(); err != nil {
		t.Fatalf("HTTP Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(ctx)
	})
	response, err := http.Post("http://"+httpServer.Addr().String()+"/publish", "application/json",
		bytes.NewBufferString(`{"topic":"valid/topic","payload":"body","qos":1}`))
	if err != nil {
		t.Fatalf("POST /publish: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("POST /publish status = %d, want %d", response.StatusCode, http.StatusServiceUnavailable)
	}
}
