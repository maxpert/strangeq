package main

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// gateTestBroker is the broker side of a bridge: it keeps the ingress
// consumer the bridge registers and counts its settlements.
type gateTestBroker struct {
	mu       sync.Mutex
	consumer *protocol.Consumer
	acks     int
	nacks    int
}

func (b *gateTestBroker) DeclareExchange(string, string, bool, bool, bool, map[string]interface{}) error {
	return nil
}

func (b *gateTestBroker) DeclareQueue(name string, _, _, _ bool, _ map[string]interface{}) (*protocol.Queue, error) {
	return &protocol.Queue{Name: name}, nil
}

func (b *gateTestBroker) BindQueue(string, string, string, map[string]interface{}) error { return nil }

func (b *gateTestBroker) PublishMessage(string, string, *protocol.Message) error { return nil }

func (b *gateTestBroker) RegisterConsumer(_, _ string, consumer *protocol.Consumer) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.consumer = consumer
	return nil
}

func (b *gateTestBroker) UnregisterConsumer(string) error { return nil }

func (b *gateTestBroker) AcknowledgeMessage(string, uint64, bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.acks++
	return nil
}

func (b *gateTestBroker) NacknowledgeMessage(string, uint64, bool, bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nacks++
	return nil
}

func (b *gateTestBroker) GetConsumers() map[string]*protocol.Consumer {
	b.mu.Lock()
	defer b.mu.Unlock()
	return map[string]*protocol.Consumer{b.consumer.ID: b.consumer}
}

func (b *gateTestBroker) settled() (acks, nacks int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.acks, b.nacks
}

// The bridge holds an AMQP ingress message while its startup gate is closed:
// the message is neither published to MQTT nor settled. Once every goroutine
// of the bubble is blocked (synctest.Wait), the bridge has done all it will do
// before the gate opens, so the absence is a fact of state, not of a wait.
func TestMQTTBridgeIngressWaitsForTheGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := &gateTestBroker{}
		gateway := mqtt.NewServer(mqtt.Config{})
		live, unsubscribe, err := gateway.SubscribeEphemeral("from/amqp")
		require.NoError(t, err)
		defer unsubscribe()
		gate := make(chan struct{})
		bridge, err := mqtt.NewBridgeWithIngressGate(broker, gateway, gate)
		require.NoError(t, err)

		broker.consumer.Messages <- &protocol.Delivery{
			DeliveryTag: 1, Exchange: mqtt.BridgeIngressExchange, RoutingKey: "from.amqp",
			Message: &protocol.Message{
				Body:    []byte("amqp-to-mqtt"),
				Headers: map[string]interface{}{"x-mqtt-qos": int32(1), "x-mqtt-retain": false},
			},
		}
		synctest.Wait()
		batch, _ := live.Take(nil)
		require.Empty(t, batch, "the bridge published ingress while the startup gate was closed")
		acks, nacks := broker.settled()
		require.Zero(t, acks+nacks, "the bridge settled ingress while the startup gate was closed")

		close(gate)
		synctest.Wait()
		batch, _ = live.Take(nil)
		require.Len(t, batch, 1, "the held message is published once the gate opens")
		require.Equal(t, "amqp-to-mqtt", string(batch[0].Payload))
		acks, nacks = broker.settled()
		require.Equal(t, 1, acks)
		require.Zero(t, nacks)
		require.NoError(t, bridge.Stop())
	})
}
