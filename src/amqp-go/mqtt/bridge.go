package mqtt

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/protocol"
)

const (
	BridgeIngressExchange = "mqtt.ingress"
	BridgeEgressExchange  = "mqtt.egress"

	bridgeIngressQueue = "\x00mqtt.bridge.ingress"
	bridgeConsumerID   = "mqtt-bridge-ingress"
	headerQoS          = "x-mqtt-qos"
	headerRetain       = "x-mqtt-retain"
)

var (
	ErrAmbiguousMQTTTopic = errors.New("mqtt bridge: topic level contains '.'")
	ErrAmbiguousAMQPKey   = errors.New("mqtt bridge: routing key contains '/'")
	ErrAMQPRoutingKeySize = errors.New("mqtt bridge: routing key exceeds 255 bytes")
)

// bridgeBroker is the broker surface needed by the bridge. Production's
// server.UnifiedBroker satisfies it without coupling this package to server.
type bridgeBroker interface {
	DeclareExchange(name, exchangeType string, durable, autoDelete, internal bool, arguments map[string]interface{}) error
	DeclareQueue(name string, durable, autoDelete, exclusive bool, arguments map[string]interface{}) (*protocol.Queue, error)
	BindQueue(queueName, exchangeName, routingKey string, arguments map[string]interface{}) error
	PublishMessage(exchangeName, routingKey string, message *protocol.Message) error
	RegisterConsumer(queueName, consumerID string, consumer *protocol.Consumer) error
	UnregisterConsumer(consumerID string) error
	AcknowledgeMessage(consumerID string, deliveryTag uint64, multiple bool) error
	NacknowledgeMessage(consumerID string, deliveryTag uint64, multiple, requeue bool) error
	GetConsumers() map[string]*protocol.Consumer
}

// MQTTTopicToAMQPRoutingKey maps MQTT '/' level separators to AMQP '.'. A
// literal '.' in a level is rejected because the mapping would be ambiguous.
func MQTTTopicToAMQPRoutingKey(topic string) (string, error) {
	if !IsValidTopicName(topic) {
		return "", fmt.Errorf("mqtt bridge: invalid MQTT topic %q", topic)
	}
	for _, level := range strings.Split(topic, "/") {
		if strings.Contains(level, ".") {
			return "", fmt.Errorf("%w: %q", ErrAmbiguousMQTTTopic, topic)
		}
	}
	if len(topic) > 255 {
		return "", fmt.Errorf("%w: %d bytes", ErrAMQPRoutingKeySize, len(topic))
	}
	return strings.ReplaceAll(topic, "/", "."), nil
}

// AMQPRoutingKeyToMQTTTopic maps AMQP '.' word separators to MQTT '/'. A
// literal '/' in a word is rejected because it would add MQTT levels.
func AMQPRoutingKeyToMQTTTopic(key string) (string, error) {
	if key == "" || strings.IndexByte(key, 0) >= 0 {
		return "", fmt.Errorf("mqtt bridge: invalid AMQP routing key %q", key)
	}
	if strings.Contains(key, "/") {
		return "", fmt.Errorf("%w: %q", ErrAmbiguousAMQPKey, key)
	}
	topic := strings.ReplaceAll(key, ".", "/")
	if !IsValidTopicName(topic) {
		return "", fmt.Errorf("mqtt bridge: routing key %q does not map to a valid MQTT topic", key)
	}
	return topic, nil
}

// Bridge owns the durable AMQP topology and the settled ingress consumer. Its
// distinct ingress and egress exchanges structurally prevent feedback loops.
type Bridge struct {
	broker bridgeBroker
	mqtt   *Server

	ctx        context.Context
	cancel     context.CancelFunc
	consumer   *protocol.Consumer
	consumerMu sync.RWMutex
	wg         sync.WaitGroup
	stopOnce   sync.Once
}

// NewBridge declares the bridge topology and starts consuming AMQP ingress.
func NewBridge(broker bridgeBroker, mqttServer *Server) (*Bridge, error) {
	return NewBridgeWithIngressGate(broker, mqttServer, nil)
}

// NewBridgeWithIngressGate installs the AMQP topology before MQTT startup.
// Ingress waits for a non-nil gate to open.
func NewBridgeWithIngressGate(broker bridgeBroker, mqttServer *Server, ingressReady <-chan struct{}) (*Bridge, error) {
	if broker == nil || mqttServer == nil {
		return nil, errors.New("mqtt bridge: broker and MQTT server are required")
	}
	for _, exchange := range []string{BridgeIngressExchange, BridgeEgressExchange} {
		if err := broker.DeclareExchange(exchange, "topic", true, false, false, nil); err != nil {
			return nil, fmt.Errorf("mqtt bridge: declare %s: %w", exchange, err)
		}
	}
	if _, err := broker.DeclareQueue(bridgeIngressQueue, true, false, false, nil); err != nil {
		return nil, fmt.Errorf("mqtt bridge: declare ingress queue: %w", err)
	}
	if err := broker.BindQueue(bridgeIngressQueue, BridgeIngressExchange, "#", nil); err != nil {
		return nil, fmt.Errorf("mqtt bridge: bind ingress queue: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	bridge := &Bridge{broker: broker, mqtt: mqttServer, ctx: ctx, cancel: cancel}
	bridge.consumer = bridge.newConsumer()
	if err := broker.RegisterConsumer(bridgeIngressQueue, bridge.consumer.ID, bridge.consumer); err != nil {
		cancel()
		return nil, fmt.Errorf("mqtt bridge: register ingress consumer: %w", err)
	}
	bridge.wg.Add(1)
	go bridge.consumeIngress(ingressReady)
	return bridge, nil
}

func (b *Bridge) newConsumer() *protocol.Consumer {
	return &protocol.Consumer{
		ID: bridgeConsumerID, Tag: bridgeConsumerID, Queue: bridgeIngressQueue,
		Messages: make(chan *protocol.Delivery, 256), Cancel: make(chan struct{}), PrefetchCount: 64,
	}
}

// PublishMQTT copies a successful MQTT publish only to mqtt.egress.
func (b *Bridge) PublishMQTT(topic string, payload []byte, qos uint8, retain bool) error {
	key, err := MQTTTopicToAMQPRoutingKey(topic)
	if err != nil {
		// MQTT allows literal dots and topic names larger than AMQP's 255-byte
		// routing-key limit. Keep the MQTT publish successful and omit only the
		// unrepresentable AMQP copy.
		if errors.Is(err, ErrAmbiguousMQTTTopic) || errors.Is(err, ErrAMQPRoutingKeySize) {
			return nil
		}
		return err
	}
	return b.broker.PublishMessage(BridgeEgressExchange, key, &protocol.Message{
		Body: append([]byte(nil), payload...), RoutingKey: key, Exchange: BridgeEgressExchange,
		DeliveryMode: 2,
		Headers:      map[string]interface{}{headerQoS: int32(qos), headerRetain: retain},
	})
}

//nolint:gocyclo // Consumer repair, decoding, and settlement remain together to preserve delivery ordering.
func (b *Bridge) consumeIngress(ingressReady <-chan struct{}) {
	defer b.wg.Done()
	if ingressReady != nil {
		select {
		case <-b.ctx.Done():
			return
		case <-ingressReady:
		}
	}
	retry := time.NewTicker(time.Second)
	defer retry.Stop()
	for {
		b.consumerMu.RLock()
		messages := b.consumer.Messages
		b.consumerMu.RUnlock()
		select {
		case <-b.ctx.Done():
			return
		case <-retry.C:
			b.ensureConsumer()
		case delivery, open := <-messages:
			if !open {
				select {
				case <-b.ctx.Done():
					return
				case <-time.After(time.Second):
				}
				_ = b.broker.UnregisterConsumer(bridgeConsumerID)
				b.ensureConsumer()
				continue
			}
			if delivery == nil || delivery.Message == nil {
				continue
			}
			requeue := false
			topic, err := AMQPRoutingKeyToMQTTTopic(delivery.RoutingKey)
			if err == nil {
				qos, retain, metadataErr := bridgeMetadata(delivery.Message.Headers)
				if metadataErr != nil {
					err = metadataErr
				} else {
					_, err = b.mqtt.PublishBridgeIngress(topic, delivery.Message.Body, qos, retain)
					requeue = err != nil
				}
			}
			if err == nil {
				_ = b.broker.AcknowledgeMessage(b.consumer.ID, delivery.DeliveryTag, false)
			} else {
				_ = b.broker.NacknowledgeMessage(b.consumer.ID, delivery.DeliveryTag, false, requeue)
			}
		}
	}
}

// ensureConsumer repairs an internal consumer removed after a cluster session
// failure. Retry is deliberately bounded to once per second.
func (b *Bridge) ensureConsumer() {
	if b.ctx.Err() != nil {
		return
	}
	if b.broker.GetConsumers()[bridgeConsumerID] != nil {
		return
	}
	consumer := b.newConsumer()
	if err := b.broker.RegisterConsumer(bridgeIngressQueue, consumer.ID, consumer); err != nil {
		return
	}
	b.consumerMu.Lock()
	b.consumer = consumer
	b.consumerMu.Unlock()
}

func bridgeMetadata(headers map[string]interface{}) (qos uint8, retain bool, err error) {
	if raw, ok := headers[headerQoS]; ok {
		var numeric int64
		switch value := raw.(type) {
		case byte:
			numeric = int64(value)
		case int8:
			numeric = int64(value)
		case int16:
			numeric = int64(value)
		case int32:
			numeric = int64(value)
		case int64:
			numeric = value
		default:
			return 0, false, fmt.Errorf("mqtt bridge: %s must be an integer", headerQoS)
		}
		if numeric < 0 || numeric > 2 {
			return 0, false, fmt.Errorf("mqtt bridge: %s must be 0, 1, or 2", headerQoS)
		}
		qos = uint8(numeric)
	}
	if raw, ok := headers[headerRetain]; ok {
		var valid bool
		retain, valid = raw.(bool)
		if !valid {
			return 0, false, fmt.Errorf("mqtt bridge: %s must be boolean", headerRetain)
		}
	}
	return qos, retain, nil
}

// Stop unregisters the AMQP consumer and waits for its goroutine to exit.
func (b *Bridge) Stop() error {
	var err error
	b.stopOnce.Do(func() {
		b.mqtt.SetBridgePublisher(nil)
		b.cancel()
		err = b.broker.UnregisterConsumer(bridgeConsumerID)
		b.wg.Wait()
	})
	return err
}
