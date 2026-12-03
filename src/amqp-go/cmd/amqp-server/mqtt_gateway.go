package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
)

type mqttRecoveryStarter struct {
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

type mqttStartupHooks struct {
	prepareBridge func() error
	activate      func()
	onRetry       func(error)
	onFatal       func(error)
	onReady       func()
}

// startMQTTAfterRecovery keeps the broker process available while cluster
// quorum forms. It binds MQTT listeners only after recovery succeeds.
func startMQTTAfterRecovery(gateway *mqtt.Server, httpServer *mqtt.HTTPServer, hooks mqttStartupHooks) *mqttRecoveryStarter {
	return startMQTTAfterRecoveryWithTiming(gateway, httpServer, hooks, 10*time.Second, time.Second)
}

func startMQTTAfterRecoveryWithTiming(
	gateway *mqtt.Server,
	httpServer *mqtt.HTTPServer,
	hooks mqttStartupHooks,
	attemptTimeout, retryDelay time.Duration,
) *mqttRecoveryStarter {
	ctx, cancel := context.WithCancel(context.Background())
	starter := &mqttRecoveryStarter{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer cancel()
		defer close(starter.done)
		if err := awaitMQTTRecovery(ctx, gateway, hooks, attemptTimeout, retryDelay); err != nil {
			if !errors.Is(err, context.Canceled) && hooks.onFatal != nil {
				hooks.onFatal(err)
			}
			return
		}
		if err := startMQTTDataPlane(gateway, httpServer); err != nil {
			if hooks.onFatal != nil {
				hooks.onFatal(err)
			}
			return
		}
		if hooks.activate != nil {
			hooks.activate()
		}
		if hooks.onReady != nil {
			hooks.onReady()
		}
	}()
	return starter
}

func awaitMQTTRecovery(
	ctx context.Context,
	gateway *mqtt.Server,
	hooks mqttStartupHooks,
	attemptTimeout, retryDelay time.Duration,
) error {
	prepareBridge := hooks.prepareBridge
	for ctx.Err() == nil {
		var err error
		if prepareBridge != nil {
			err = prepareBridge()
			if err == nil {
				prepareBridge = nil
			} else if isFatalMQTTPreparationError(err) {
				return err
			}
		}
		if err == nil {
			attemptCtx, attemptCancel := context.WithTimeout(ctx, attemptTimeout)
			err = gateway.RecoverStoredWills(attemptCtx)
			attemptCancel()
		}
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if hooks.onRetry != nil {
			hooks.onRetry(err)
		}
		if !waitMQTTRetry(ctx, retryDelay) {
			return ctx.Err()
		}
	}
	return ctx.Err()
}

func isFatalMQTTPreparationError(err error) bool {
	return !errors.Is(err, cluster.ErrUnavailable) &&
		!errors.Is(err, cluster.ErrUncertain) &&
		!errors.Is(err, context.DeadlineExceeded)
}

func startMQTTDataPlane(gateway *mqtt.Server, httpServer *mqtt.HTTPServer) error {
	if err := gateway.Start(); err != nil {
		return err
	}
	if httpServer != nil {
		return httpServer.Start()
	}
	return nil
}

func waitMQTTRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *mqttRecoveryStarter) Stop() {
	if s == nil {
		return
	}
	s.once.Do(s.cancel)
	<-s.done
}

func newMQTTGateway(cfg *mqtt.Config, node *cluster.Node, broker *server.ClusterBroker) (*mqtt.Server, error) {
	if cfg == nil || node == nil || broker == nil || node.MQTTMachine() == nil {
		return nil, errors.New("clustered MQTT persistence backend is unavailable")
	}
	serverConfig := *cfg
	_, nodeID := node.Identity()
	store, err := mqtt.NewClusterSessionStore(mqtt.ClusterStoreConfig{
		NodeID: nodeID, Machine: node.MQTTMachine(), Submitter: node, Placement: node,
		OfflineQueues: mqtt.NewClusterQueueStore(broker),
	})
	if err != nil {
		return nil, err
	}
	serverConfig.PersistentStore = store
	serverConfig.ForwardLive = func(
		nodes []uint64,
		topic string,
		payload []byte,
		qos byte,
		retain bool,
		properties mqtt.Properties,
		shared []mqtt.SharedTarget,
	) int {
		body, err := mqtt.EncodePeerPublish(topic, payload, qos, retain, properties, shared)
		if err != nil {
			return 0
		}
		return node.ForwardMQTT(nodes, body)
	}
	gateway := mqtt.NewServer(serverConfig)
	node.SetMQTTOnChange(func(event clustermqtt.ChangeEvent) {
		store.OnChange(event)
		if event.Kind == clustermqtt.ChangeSessionClaimed {
			gateway.FenceSupersededSession(event.ClientID, event.SessionEpoch)
		}
	})
	store.Refresh()
	node.SetMQTTLiveReceiver(gateway.ReceivePeerPublish)
	return gateway, nil
}

// configureMQTTBridge is the single option gate shared by main and the wire
// integration test. A disabled bridge declares no topology and installs no
// publish callback.
func configureMQTTBridge(
	enabled bool,
	broker *server.ClusterBroker,
	gateway *mqtt.Server,
	ingressReady <-chan struct{},
) (*mqtt.Bridge, error) {
	if !enabled {
		return nil, nil
	}
	bridge, err := mqtt.NewBridgeWithIngressGate(broker, gateway, ingressReady)
	if err != nil {
		return nil, err
	}
	gateway.SetBridgePublisher(bridge)
	return bridge, nil
}
