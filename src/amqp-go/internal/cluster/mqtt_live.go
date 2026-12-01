package cluster

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"time"
)

const mqttLiveTimeout = time.Second

// SetMQTTLiveReceiver installs the local delivery callback. A broker without a
// local MQTT listener continues to participate in the MQTT Raft group.
func (n *Node) SetMQTTLiveReceiver(fn func(context.Context, []byte) (int, error)) {
	if fn == nil {
		n.mqttLive.Store(nil)
		return
	}
	n.mqttLive.Store(&fn)
}

// ReceiveMQTTLive delivers one authenticated peer publication to this local
// broker and returns its delivery count.
func (n *Node) ReceiveMQTTLive(ctx context.Context, body []byte) ([]byte, error) {
	fn := n.mqttLive.Load()
	if fn == nil {
		return nil, nil
	}
	count, err := (*fn)(ctx, body)
	if err != nil {
		return nil, err
	}
	count64 := int64(count)
	if count64 < 0 || count64 > math.MaxUint32 {
		return nil, fmt.Errorf("MQTT live delivery count out of range: %d", count)
	}
	return binary.BigEndian.AppendUint32(nil, uint32(count64)), nil
}

// ForwardMQTTLive fans a live notification out to enrolled brokers. The
// encoder runs only when there are peers and admission succeeds. A non-nil
// fallback packet selects the shared-subscription endpoint and allows a plain
// retry if the peer definitively lacks it.
func (n *Node) ForwardMQTTLive(encode func() (wire, fallback []byte, err error), reportOwners bool) (
	deliveryCount int, online map[uint64]bool,
) {
	client := n.peerClient()
	peers := n.view().Nodes
	if reportOwners {
		online = map[uint64]bool{n.cfg.Peer.ID: true}
	}
	if client == nil || len(peers) < 2 || n.mqttLiveSlots == nil {
		return 0, online
	}
	ctx, cancel := context.WithTimeout(n.ctx, mqttLiveTimeout)
	defer cancel()
	select {
	case n.mqttLiveSlots <- struct{}{}:
		defer func() { <-n.mqttLiveSlots }()
	case <-ctx.Done():
		// No remote delivery was attempted. Persist eligible deliveries for
		// the other owners instead of acknowledging a publish that lost them.
		return 0, online
	}
	body, fallback, err := encode()
	if err != nil {
		return 0, online
	}

	var mu sync.Mutex
	var delivered uint64
	var all sync.WaitGroup
	for _, peer := range peers {
		if peer.ID == n.cfg.Peer.ID || peer.Address == "" {
			continue
		}
		all.Go(func() {
			var reply []byte
			var err error
			if fallback == nil {
				reply, err = client.MQTTLive(ctx, peer.Address, body)
			} else {
				reply, err = client.MQTTLiveShared(ctx, peer.Address, body, fallback)
			}
			if err == nil && len(reply) == 4 {
				mu.Lock()
				delivered += uint64(binary.BigEndian.Uint32(reply))
				if online != nil {
					online[peer.ID] = true
				}
				mu.Unlock()
			}
		})
	}
	all.Wait()
	return int(delivered), online
}
