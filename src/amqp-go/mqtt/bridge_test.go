package mqtt

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
)

func TestBridgeConcreteTopicTranslation(t *testing.T) {
	tests := []struct {
		topic string
		key   string
	}{
		{"single", "single"},
		{"sensors/room1/temp", "sensors.room1.temp"},
		{"/leading/slash", ".leading.slash"},
		{"trailing/slash/", "trailing.slash."},
		{"a//b", "a..b"},
	}
	for _, test := range tests {
		key, err := MQTTTopicToAMQPRoutingKey(test.topic)
		if err != nil || key != test.key {
			t.Errorf("MQTTTopicToAMQPRoutingKey(%q) = %q, %v; want %q", test.topic, key, err, test.key)
			continue
		}
		topic, err := AMQPRoutingKeyToMQTTTopic(key)
		if err != nil || topic != test.topic {
			t.Errorf("AMQPRoutingKeyToMQTTTopic(%q) = %q, %v; want %q", key, topic, err, test.topic)
		}
	}
}

func TestBridgeConcreteTopicTranslationRejectsAmbiguity(t *testing.T) {
	if _, err := MQTTTopicToAMQPRoutingKey("sensor/v1.2/temp"); !errors.Is(err, ErrAmbiguousMQTTTopic) {
		t.Fatalf("MQTT ambiguity error = %v", err)
	}
	if _, err := AMQPRoutingKeyToMQTTTopic("sensor/room.temp"); !errors.Is(err, ErrAmbiguousAMQPKey) {
		t.Fatalf("AMQP ambiguity error = %v", err)
	}
	if _, err := MQTTTopicToAMQPRoutingKey(strings.Repeat("a", 256)); !errors.Is(err, ErrAMQPRoutingKeySize) {
		t.Fatal("256-byte routing key unexpectedly accepted")
	}
	for _, invalid := range []string{"", "a.+", "a.#", "a\x00b"} {
		if _, err := AMQPRoutingKeyToMQTTTopic(invalid); err == nil {
			t.Errorf("AMQPRoutingKeyToMQTTTopic(%q) succeeded", invalid)
		}
	}
}

func TestBridgeMetadata(t *testing.T) {
	qos, retain, err := bridgeMetadata(map[string]interface{}{headerQoS: int32(1), headerRetain: true})
	if err != nil || qos != 1 || !retain {
		t.Fatalf("bridgeMetadata = %d, %v, %v", qos, retain, err)
	}
	if _, _, err := bridgeMetadata(map[string]interface{}{headerQoS: int32(3)}); err == nil {
		t.Fatal("qos 3 unexpectedly accepted")
	}
	for _, invalid := range []interface{}{int16(256), int32(256), int64(256), int32(-1)} {
		if _, _, err := bridgeMetadata(map[string]interface{}{headerQoS: invalid}); err == nil {
			t.Errorf("qos value %v unexpectedly accepted", invalid)
		}
	}
	if _, _, err := bridgeMetadata(map[string]interface{}{headerRetain: "true"}); err == nil {
		t.Fatal("string retain unexpectedly accepted")
	}
}

type bridgeTestBroker struct {
	mu            sync.Mutex
	consumers     map[string]*protocol.Consumer
	registrations int
}

func (b *bridgeTestBroker) DeclareExchange(string, string, bool, bool, bool, map[string]interface{}) error {
	return nil
}
func (b *bridgeTestBroker) DeclareQueue(name string, _, _, _ bool, _ map[string]interface{}) (*protocol.Queue, error) {
	return protocol.NewQueue(name, true, false, false, nil), nil
}
func (b *bridgeTestBroker) BindQueue(string, string, string, map[string]interface{}) error {
	return nil
}
func (b *bridgeTestBroker) PublishMessage(string, string, *protocol.Message) error { return nil }
func (b *bridgeTestBroker) RegisterConsumer(_ string, id string, consumer *protocol.Consumer) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.consumers == nil {
		b.consumers = make(map[string]*protocol.Consumer)
	}
	b.consumers[id] = consumer
	b.registrations++
	return nil
}
func (b *bridgeTestBroker) UnregisterConsumer(id string) error {
	b.mu.Lock()
	delete(b.consumers, id)
	b.mu.Unlock()
	return nil
}
func (b *bridgeTestBroker) AcknowledgeMessage(string, uint64, bool) error { return nil }
func (b *bridgeTestBroker) NacknowledgeMessage(string, uint64, bool, bool) error {
	return nil
}
func (b *bridgeTestBroker) GetConsumers() map[string]*protocol.Consumer {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[string]*protocol.Consumer, len(b.consumers))
	for id, consumer := range b.consumers {
		out[id] = consumer
	}
	return out
}

func TestBridgeClosedConsumerChannelRecoversWithoutSpin(t *testing.T) {
	broker := &bridgeTestBroker{}
	bridge, err := NewBridge(broker, NewServer(Config{}))
	if err != nil {
		t.Fatalf("NewBridge: %v", err)
	}
	close(bridge.consumer.Messages)
	time.Sleep(100 * time.Millisecond)
	broker.mu.Lock()
	registrations := broker.registrations
	broker.mu.Unlock()
	if registrations != 1 {
		t.Fatalf("closed channel retried too quickly: %d registrations", registrations)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		broker.mu.Lock()
		registrations = broker.registrations
		broker.mu.Unlock()
		if registrations == 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if registrations != 2 {
		t.Fatalf("closed channel was not recovered: %d registrations", registrations)
	}
	if err := bridge.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}
