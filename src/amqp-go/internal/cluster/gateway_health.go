package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"syscall"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// A queue releases the sessions of a dead gateway process at once, as a
// RabbitMQ classic queue requeues a dead channel's unacked messages
// (rabbit_amqqueue_process handle_ch_down). The group's leader proposes
// GatewayDown when it has proof the process is gone; silence is left to the
// session lease. Design: nodedown-arch.md sections 3.3 and 3.4.
const (
	gatewayProbeInterval = 250 * time.Millisecond
	gatewayProbeTimeout  = 500 * time.Millisecond
	gatewaySweepInterval = 5 * time.Second
	gatewayProposals     = 16
)

// gatewayMachine is a queue machine that lists the gateway processes holding
// a session in its applied state.
type gatewayMachine interface {
	Gateways([]clusterqueue.Gateway) []clusterqueue.Gateway
}

// probeOutcome is what one status probe of a peer proved.
type probeOutcome struct {
	node uint64
	// boot is the verified boot ID the peer answered with (0: no verified
	// answer of that node).
	boot uint64
	// refused is a connection refusal: the host answered and nothing
	// listens on the peer port.
	refused bool
}

// classifyProbe turns a status probe's result into evidence. Only a verified
// answer as the probed node and a refusal count; a timeout, reset, EOF, HTTP
// error, failed HMAC, another node's answer or a boot of 0 prove nothing.
func classifyProbe(node uint64, raw []byte, err error) probeOutcome {
	if err != nil {
		return probeOutcome{node: node, refused: errors.Is(err, syscall.ECONNREFUSED)}
	}
	var pv PeerVersion
	if json.Unmarshal(raw, &pv) != nil || pv.NodeID != node {
		return probeOutcome{node: node}
	}
	return probeOutcome{node: node, boot: pv.Boot}
}

// peerHealth is one peer's evidence: the boot of its last verified answer and
// the refusals since.
type peerHealth struct {
	boot     uint64
	refusals int
}

// gatewayHealth is this node's local verdict table. It is never replicated:
// verdicts decide only whether a leader proposes.
type gatewayHealth struct {
	self  clusterqueue.Gateway
	peers map[uint64]peerHealth
}

// record applies one probe and reports whether a verdict may have changed.
func (h *gatewayHealth) record(o probeOutcome) bool {
	before := h.peers[o.node]
	after := before
	switch {
	case o.refused:
		after.refusals++
	case o.boot != 0:
		after = peerHealth{boot: o.boot}
	default:
		// No evidence, and the refusals are no longer consecutive.
		after.refusals = 0
	}
	if h.peers == nil {
		h.peers = map[uint64]peerHealth{}
	}
	h.peers[o.node] = after
	return after.boot != before.boot || (after.refusals >= 2) != (before.refusals >= 2)
}

// dead reports proof that gateway process g has exited. Boot IDs are the
// process start time, so a boot older than the node's last verified answer
// is a process that was replaced (E1); a newer one may be a process no probe
// has reached yet, and is never judged. E0: this node with another boot. E2:
// two consecutive refusals of the port the answering process held.
func (h *gatewayHealth) dead(g clusterqueue.Gateway) bool {
	if g.Node == h.self.Node {
		return g.Boot != h.self.Boot
	}
	p, known := h.peers[g.Node]
	if !known || p.boot == 0 {
		return false
	}
	return g.Boot < p.boot || g.Boot == p.boot && p.refusals >= 2
}

// sweepDue reports whether the leader must re-read its groups: a verdict
// changed, it gained a group since the last sweep, or a sweep interval passed
// (an open that committed after the last sweep).
func sweepDue(changed bool, led, previous map[uint64]bool, last, now time.Time) bool {
	if changed || now.Sub(last) >= gatewaySweepInterval {
		return true
	}
	for id := range led {
		if !previous[id] {
			return true
		}
	}
	return false
}

type gatewayProposal struct {
	group   uint64
	gateway clusterqueue.Gateway
}

// proposalDone ends a proposal; failed asks the next round to sweep again
// (a leader that cannot accept a proposal yet, during a leadership change).
type proposalDone struct {
	gatewayProposal
	failed bool
}

// gatewayLoop probes every peer each interval and, on the groups this node
// leads, proposes GatewayDown for each gateway process with proof of death.
// It holds no history beyond the verdicts: the dead set is recomputed from
// applied state, so a new leader derives it on gaining a group, as a
// RabbitMQ quorum leader re-monitors at state_enter(leader).
func (n *Node) gatewayLoop() {
	defer n.wg.Done()
	tick := time.NewTicker(gatewayProbeInterval)
	defer tick.Stop()
	health := gatewayHealth{self: clusterqueue.Gateway{Node: n.cfg.Peer.ID, Boot: n.boot}}
	outcomes := make(chan probeOutcome, 16)
	done := make(chan proposalDone, gatewayProposals)
	probing := map[uint64]bool{}
	proposing := map[gatewayProposal]bool{}
	led := map[uint64]bool{}
	changed := true
	var lastSweep time.Time
	for {
		select {
		case <-n.ctx.Done():
			return
		case o := <-outcomes:
			delete(probing, o.node)
			changed = health.record(o) || changed
		case p := <-done:
			delete(proposing, p.gatewayProposal)
			changed = p.failed || changed
		case now := <-tick.C:
			n.startProbes(probing, outcomes)
			previous := led
			led = n.ledDataGroups()
			swept := sweepDue(changed, led, previous, lastSweep, now)
			if swept {
				changed, lastSweep = false, now
				n.sweepGateways(&health, led, proposing, done, now)
			}
			if n.observeGatewayRound != nil {
				n.observeGatewayRound(swept)
			}
		}
	}
}

func (n *Node) startProbes(probing map[uint64]bool, outcomes chan<- probeOutcome) {
	peers := n.view().Nodes
	if len(peers) < 2 {
		return
	}
	client := n.peerClient()
	if client == nil {
		return
	}
	for _, peer := range peers {
		if peer.ID == n.cfg.Peer.ID || peer.Address == "" || probing[peer.ID] {
			continue
		}
		probing[peer.ID] = true
		go func() {
			ctx, cancel := context.WithTimeout(n.ctx, gatewayProbeTimeout)
			raw, err := client.Status(ctx, peer.Address)
			cancel()
			select {
			case outcomes <- classifyProbe(peer.ID, raw, err):
			case <-n.ctx.Done():
			}
		}()
	}
}

// ledDataGroups is the queue groups this node leads; the control groups hold
// no queue sessions.
func (n *Node) ledDataGroups() map[uint64]bool {
	led := map[uint64]bool{}
	n.groupsMu.RLock()
	defer n.groupsMu.RUnlock()
	for id, g := range n.groups {
		if id != catalogID && id != authGroupID && id != mqttGroupID && g.Status().Leader == n.cfg.Peer.ID {
			led[id] = true
		}
	}
	return led
}

// sweepGateways reads each led group's gateways from applied state, a
// leader-local read: a stale one misses a proposal the next sweep makes, or
// makes one that applies as a no-op.
func (n *Node) sweepGateways(health *gatewayHealth, led map[uint64]bool, proposing map[gatewayProposal]bool,
	done chan<- proposalDone, now time.Time) {
	var listed []clusterqueue.Gateway
	for id := range led {
		g := n.group(id)
		if g == nil {
			continue
		}
		listed = listed[:0]
		_ = g.ObserveMachine(func(m clusterraft.Machine) {
			if gm, ok := m.(gatewayMachine); ok {
				listed = gm.Gateways(listed)
			}
		})
		for _, gateway := range listed {
			p := gatewayProposal{group: id, gateway: gateway}
			if !health.dead(gateway) || proposing[p] || len(proposing) >= gatewayProposals {
				continue
			}
			proposing[p] = true
			n.wg.Add(1)
			go n.proposeGatewayDown(g, p, now, done)
		}
	}
}

// proposeGatewayDown proposes until the group lists the gateway no more: one
// command releases at most a batch of sessions.
func (n *Node) proposeGatewayDown(g *clusterraft.Group, p gatewayProposal, now time.Time, done chan<- proposalDone) {
	defer n.wg.Done()
	result := proposalDone{gatewayProposal: p}
	defer func() { done <- result }()
	command := n.cfg.GatewayDownCommand(p.gateway.Node, p.gateway.Boot, now)
	for {
		ctx, cancel := context.WithTimeout(n.ctx, time.Second)
		_, err := g.Propose(ctx, command)
		cancel()
		if err != nil {
			result.failed = true
			return
		}
		listed := false
		_ = g.ObserveMachine(func(m clusterraft.Machine) {
			if gm, ok := m.(gatewayMachine); ok {
				for _, gateway := range gm.Gateways(nil) {
					listed = listed || gateway == p.gateway
				}
			}
		})
		if !listed {
			return
		}
	}
}
