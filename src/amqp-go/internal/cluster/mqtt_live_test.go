package cluster

import (
	"context"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterwire"
)

func TestMQTTLiveSaturatedSenderPreservesOfflineFallback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	node := &Node{
		cfg:           Config{Peer: Peer{ID: 1}},
		ctx:           ctx,
		client:        &clusterwire.Client{},
		mqttLiveSlots: make(chan struct{}, 1),
	}
	node.current.Store(&view{Nodes: []Peer{{ID: 1}, {ID: 2}}})
	node.mqttLiveSlots <- struct{}{}

	count, online := node.ForwardMQTTLive(func() ([]byte, []byte, error) {
		t.Fatal("sender without admission must not encode or send")
		return nil, nil, nil
	}, true)
	if count != 0 || len(online) != 1 || !online[1] {
		t.Fatalf("live delivery count = %d, reachable owners = %v", count, online)
	}
}
