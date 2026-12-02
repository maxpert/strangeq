package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterwire"
)

const (
	mqttForwardTimeout = time.Second
	// mqttForwardInFlight bounds the batches in flight to one peer. A publisher
	// has at most one forward outstanding, so its order holds at any bound.
	mqttForwardInFlight = 4
	// maxMQTTForwardBatchBytes keeps a batch well inside the peer body limit.
	maxMQTTForwardBatchBytes = 4 << 20
)

var errMQTTForwardBatch = errors.New("cluster: invalid MQTT forward batch")

// SetMQTTLiveReceiver installs the local delivery callback for one forwarded
// publication. A broker without a local MQTT listener continues to
// participate in the MQTT Raft group.
func (n *Node) SetMQTTLiveReceiver(fn func(context.Context, []byte) (int, error)) {
	if fn == nil {
		n.mqttLive.Store(nil)
		return
	}
	n.mqttLive.Store(&fn)
}

// ReceiveMQTTForward delivers one batch of forwarded publications to this
// local broker, in order, and replies with each one's delivery count.
func (n *Node) ReceiveMQTTForward(ctx context.Context, body []byte) ([]byte, error) {
	entries, err := decodeMQTTForwardBatch(body)
	if err != nil {
		return nil, err
	}
	reply := make([]byte, 0, 4*len(entries))
	fn := n.mqttLive.Load()
	for _, entry := range entries {
		count := 0
		if fn != nil {
			// A publication the receiver rejects delivered nothing; the rest
			// of the batch still goes.
			count, _ = (*fn)(ctx, entry)
		}
		if count < 0 || int64(count) > math.MaxUint32 {
			return nil, fmt.Errorf("MQTT forward delivery count out of range: %d", count)
		}
		reply = binary.BigEndian.AppendUint32(reply, uint32(count)) // #nosec G115 -- range checked above.
	}
	return reply, nil
}

// ForwardMQTT sends one encoded publication to each of nodes and returns the
// deliveries they report. Publications to one peer are batched: while that
// peer has mqttForwardInFlight batches outstanding, new ones queue and leave
// together in the next. A forward that fails delivered nothing.
func (n *Node) ForwardMQTT(nodes []uint64, body []byte) int {
	client := n.peerClient()
	if client == nil || len(nodes) == 0 {
		return 0
	}
	peers := n.view().Nodes
	waits := make([]*mqttForward, 0, len(nodes))
	for _, id := range nodes {
		if id == n.cfg.Peer.ID {
			continue
		}
		for _, peer := range peers {
			if peer.ID == id && peer.Address != "" {
				waits = append(waits, n.mqttLane(id).enqueue(n, peer.Address, body))
				break
			}
		}
	}
	delivered := 0
	for _, w := range waits {
		<-w.done
		delivered += int(w.count)
	}
	return delivered
}

type mqttForward struct {
	body  []byte
	count uint32
	done  chan struct{}
}

// mqttLane batches the forwards to one peer.
type mqttLane struct {
	mu       sync.Mutex
	pending  []*mqttForward
	inFlight int
}

func (n *Node) mqttLane(id uint64) *mqttLane {
	n.mqttLanesMu.Lock()
	defer n.mqttLanesMu.Unlock()
	if n.mqttLanes == nil {
		n.mqttLanes = make(map[uint64]*mqttLane)
	}
	lane := n.mqttLanes[id]
	if lane == nil {
		lane = &mqttLane{}
		n.mqttLanes[id] = lane
	}
	return lane
}

func (l *mqttLane) enqueue(n *Node, address string, body []byte) *mqttForward {
	f := &mqttForward{body: body, done: make(chan struct{})}
	l.mu.Lock()
	l.pending = append(l.pending, f)
	batch := l.takeLocked()
	l.mu.Unlock()
	if batch != nil {
		go l.send(n, address, batch)
	}
	return f
}

// takeLocked removes the next batch when a send slot is free.
func (l *mqttLane) takeLocked() []*mqttForward {
	if l.inFlight >= mqttForwardInFlight || len(l.pending) == 0 {
		return nil
	}
	size, end := 0, 0
	for end < len(l.pending) && end < clusterwire.MaxMQTTForwardBatch {
		size += len(l.pending[end].body)
		if end > 0 && size > maxMQTTForwardBatchBytes {
			break
		}
		end++
	}
	batch := l.pending[:end:end]
	l.pending = l.pending[end:]
	l.inFlight++
	return batch
}

func (l *mqttLane) send(n *Node, address string, batch []*mqttForward) {
	for batch != nil {
		counts := n.postMQTTForward(address, batch)
		for i, f := range batch {
			if i < len(counts) {
				f.count = counts[i]
			}
			close(f.done)
		}
		l.mu.Lock()
		l.inFlight--
		batch = l.takeLocked()
		l.mu.Unlock()
	}
}

func (n *Node) postMQTTForward(address string, batch []*mqttForward) []uint32 {
	client := n.peerClient()
	if client == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(n.ctx, mqttForwardTimeout)
	defer cancel()
	reply, err := client.MQTTForward(ctx, address, encodeMQTTForwardBatch(batch))
	if err != nil || len(reply) != 4*len(batch) {
		return nil
	}
	counts := make([]uint32, len(batch))
	for i := range counts {
		counts[i] = binary.BigEndian.Uint32(reply[4*i:])
	}
	return counts
}

func encodeMQTTForwardBatch(batch []*mqttForward) []byte {
	size := 0
	for _, f := range batch {
		size += binary.MaxVarintLen32 + len(f.body)
	}
	out := make([]byte, 0, size)
	for _, f := range batch {
		out = binary.AppendUvarint(out, uint64(len(f.body)))
		out = append(out, f.body...)
	}
	return out
}

func decodeMQTTForwardBatch(body []byte) ([][]byte, error) {
	var entries [][]byte
	for len(body) > 0 {
		if len(entries) == clusterwire.MaxMQTTForwardBatch {
			return nil, errMQTTForwardBatch
		}
		size, n := binary.Uvarint(body)
		if n <= 0 || size == 0 || size > uint64(len(body)-n) {
			return nil, errMQTTForwardBatch
		}
		entries = append(entries, body[n:n+int(size)]) // #nosec G115 -- size is at most len(body).
		body = body[n+int(size):]                      // #nosec G115 -- as above.
	}
	if len(entries) == 0 {
		return nil, errMQTTForwardBatch
	}
	return entries, nil
}
