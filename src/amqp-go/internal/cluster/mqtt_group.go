package cluster

import (
	"context"
	"errors"
	"time"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// mqttGroupID is the reserved Raft group ID for the optional replicated MQTT
// session and retained-message state machine (sibling to catalogID and authGroupID).
const mqttGroupID = ^uint64(2)

// ErrMQTTGroupDisabled is returned by SubmitMQTT when the node was opened
// without Config.EnableMQTTGroup.
var ErrMQTTGroupDisabled = errors.New("cluster mqtt group is not enabled")

func (n *Node) initMQTTMachine() {
	if !n.cfg.EnableMQTTGroup {
		return
	}
	if n.cfg.MQTTOnChange != nil {
		fn := n.cfg.MQTTOnChange
		n.mqttOnChange.Store(&fn)
	}
	n.mqttMachine = clustermqtt.NewMachine(func(ev clustermqtt.ChangeEvent) {
		if fn := n.mqttOnChange.Load(); fn != nil {
			(*fn)(ev)
		}
	})
}

// MQTTMachine returns the local replicated MQTT state machine, or nil when
// Config.EnableMQTTGroup is false.
func (n *Node) MQTTMachine() *clustermqtt.Machine {
	return n.mqttMachine
}

// SetMQTTOnChange installs or clears the callback invoked after every
// committed mutation or snapshot restore on the MQTT state machine.
// The callback runs on the Raft apply goroutine and must not block.
func (n *Node) SetMQTTOnChange(fn func(clustermqtt.ChangeEvent)) {
	if fn == nil {
		n.mqttOnChange.Store(nil)
		return
	}
	n.mqttOnChange.Store(&fn)
}

// SubmitMQTT proposes an encoded clustermqtt.Command through the MQTT Raft
// group and returns the encoded clustermqtt.Reply from Machine.Apply.
func (n *Node) SubmitMQTT(ctx context.Context, cmd []byte) ([]byte, error) {
	if n.mqttMachine == nil {
		return nil, ErrMQTTGroupDisabled
	}
	if err := n.Ready(); err != nil {
		return nil, err
	}
	return n.submit(ctx, mqttGroupID, cmd)
}

func (n *Node) ensureLocalMQTT(v view) {
	if !n.cfg.EnableMQTTGroup {
		return
	}
	p := v.Catalog
	p.Group = mqttGroupID
	n.ensureLocal(v, p)
}

// reconcileMQTT keeps the MQTT Raft group's voter set aligned with the catalog
// target voters without reporting placement changes back into the catalog.
func (n *Node) reconcileMQTT(g *clusterraft.Group) {
	st := g.Status()
	if st.Leader != n.cfg.Peer.ID || len(st.Voters) < 1 {
		return
	}
	v := n.view()
	wanted := desiredMembers(v, mqttGroupID)
	ctx, cancel := context.WithTimeout(n.ctx, 2*time.Second)
	defer cancel()

	for _, learner := range st.Learners {
		if !contains(wanted, learner) {
			_ = g.Remove(ctx, learner)
		} else if g.CaughtUp(learner) {
			_ = g.Promote(ctx, learner)
		}
		return
	}
	if len(st.Voters) > len(wanted) {
		for _, voter := range st.Voters {
			if voter != st.Leader && !contains(wanted, voter) {
				_ = g.Remove(ctx, voter)
				return
			}
		}
		for _, target := range wanted {
			if target != st.Leader && !v.isDraining(target) && !n.excludedPeer(target) && g.CaughtUp(target) {
				_ = g.TransferLeadership(ctx, target)
				return
			}
		}
		return
	}
	for _, target := range wanted {
		if !contains(st.Voters, target) {
			_ = g.AddLearner(ctx, target)
			return
		}
	}
	if v.isDraining(st.Leader) {
		for _, target := range wanted {
			if target != st.Leader && !v.isDraining(target) && !n.excludedPeer(target) && g.CaughtUp(target) {
				_ = g.TransferLeadership(ctx, target)
				return
			}
		}
	}
}
