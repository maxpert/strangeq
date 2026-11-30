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

func startMQTTAfterRecoveryWithTiming(gateway *mqtt.Server, httpServer *mqtt.HTTPServer, hooks mqttStartupHooks, attemptTimeout, retryDelay time.Duration) *mqttRecoveryStarter {
	ctx, cancel := context.WithCancel(context.Background())
	starter := &mqttRecoveryStarter{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(starter.done)
		prepareBridge := hooks.prepareBridge
		for ctx.Err() == nil {
			var err error
			if prepareBridge != nil {
				err = prepareBridge()
				if err == nil {
					prepareBridge = nil
				} else if !errors.Is(err, cluster.ErrUnavailable) && !errors.Is(err, cluster.ErrUncertain) &&
					!errors.Is(err, context.DeadlineExceeded) {
					if hooks.onFatal != nil {
						hooks.onFatal(err)
					}
					return
				}
			}
			if err == nil {
				attemptCtx, attemptCancel := context.WithTimeout(ctx, attemptTimeout)
				err = gateway.RecoverStoredWills(attemptCtx)
				attemptCancel()
			}
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return
			}
			if hooks.onRetry != nil {
				hooks.onRetry(err)
			}
			if !waitMQTTRetry(ctx, retryDelay) {
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		if err := gateway.Start(); err != nil {
			if hooks.onFatal != nil {
				hooks.onFatal(err)
			}
			return
		}
		if httpServer != nil {
			if err := httpServer.Start(); err != nil {
				if hooks.onFatal != nil {
					hooks.onFatal(err)
				}
				return
			}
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

func newMQTTGateway(cfg mqtt.Config, node *cluster.Node, broker *server.ClusterBroker) (*mqtt.Server, error) {
	if node == nil || broker == nil || node.MQTTMachine() == nil {
		return nil, errors.New("clustered MQTT persistence backend is unavailable")
	}
	_, nodeID := node.Identity()
	store, err := mqtt.NewClusterSessionStore(mqtt.ClusterStoreConfig{
		NodeID: nodeID, Machine: node.MQTTMachine(), Submitter: node,
		OfflineQueues: mqtt.NewClusterQueueStore(broker),
	})
	if err != nil {
		return nil, err
	}
	cfg.PersistentStore = store
	cfg.ForwardLive = func(topic string, payload []byte, qos byte, properties mqtt.Properties, shared []mqtt.SharedTarget) (int, map[uint64]bool) {
		return node.ForwardMQTTLive(func() ([]byte, []byte, error) {
			return mqtt.EncodePeerPublish(topic, payload, qos, properties, shared)
		}, qos > 0)
	}
	gateway := mqtt.NewServer(cfg)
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
func configureMQTTBridge(enabled bool, broker *server.ClusterBroker, gateway *mqtt.Server, ingressReady <-chan struct{}) (*mqtt.Bridge, error) {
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
