package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"syscall"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
)

// A queue releases the sessions of a dead gateway process at once, as a
// RabbitMQ classic queue requeues a dead channel's unacked messages
// (rabbit_amqqueue_process handle_ch_down). The group's leader proposes
// GatewayDown when it has proof the process is gone; silence is left to the
// session lease. Design: nodedown-arch.md sections 3.3 and 3.4,
// nodedown-fast.md and its review (rule W).
const (
	// gatewayRedialInterval paces the dials of a peer with no stream after
	// a refusal or an unverified answer, the samples E2 needs.
	gatewayRedialInterval = 250 * time.Millisecond
	// gatewayRedialBackoff paces them after a dial that timed out: a paused
	// peer's kernel still accepts, and every dial would queue in its backlog.
	gatewayRedialBackoff = 2 * time.Second
	gatewayDialTimeout   = 500 * time.Millisecond
	// gatewayTick is the leadership-gain check; verdicts and completions
	// sweep at once.
	gatewayTick          = 250 * time.Millisecond
	gatewaySweepInterval = 5 * time.Second
	gatewayProposals     = 16
)

// gatewayRefusalBurst is when a lost stream's endpoint is dialed: a first
// dial can reach a listener that is about to close (a kill in progress, or a
// Close between canceling its handlers and releasing the port).
var gatewayRefusalBurst = [...]time.Duration{0, 5 * time.Millisecond, 20 * time.Millisecond}

// gatewayMachine is a queue machine that lists the gateway processes holding
// a session in its applied state.
type gatewayMachine interface {
	Gateways([]clusterqueue.Gateway) []clusterqueue.Gateway
}

// probeOutcome is what one dial or stream of a peer proved.
type probeOutcome struct {
	node uint64
	// boot is the verified boot ID the peer answered with (0: no verified
	// answer of that node).
	boot uint64
	// refused is a connection refusal: the host answered and nothing
	// listens on the peer port.
	refused bool
	// lost marks a refusal of the endpoint of a verified stream that the
	// peer's side ended: rule W, two independent signals at once.
	lost bool
}

// classifyProbe turns a watch dial's result into evidence. Only a verified
// frame 0 as the dialed node and a refusal count; a timeout, reset, EOF, HTTP
// error, failed HMAC, another node's answer or a boot of 0 prove nothing.
func classifyProbe(node uint64, raw []byte, err error) probeOutcome {
	if err != nil {
		return probeOutcome{node: node, refused: refused(err)}
	}
	var pv PeerVersion
	if json.Unmarshal(raw, &pv) != nil || pv.NodeID != node {
		return probeOutcome{node: node}
	}
	return probeOutcome{node: node, boot: pv.Boot}
}

func refused(err error) bool { return errors.Is(err, syscall.ECONNREFUSED) }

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

// record applies one outcome and reports whether a verdict may have changed.
// A verified answer resets the refusals, so a verdict on a boot that answers
// again is withdrawn.
func (h *gatewayHealth) record(o probeOutcome) bool {
	before := h.peers[o.node]
	after := before
	switch {
	case o.refused:
		after.refusals++
		if o.lost {
			after.refusals = max(after.refusals, 2)
		}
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
// is a process that was replaced (E1); a newer one may be a process no dial
// has reached yet, and is never judged. E0: this node with another boot. E2:
// two consecutive refusals of the port the answering process held. W: its
// verified stream failed from its side and its endpoint then refused.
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

// sweepDue reports whether the leader must re-read its groups on a tick: it
// gained a group since the last sweep, a failed proposal asked for one, or a
// sweep interval passed (an open that committed after the last sweep).
func sweepDue(changed bool, led, previous map[uint64]bool, last, now time.Time, interval time.Duration) bool {
	if changed || now.Sub(last) >= interval {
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

// proposalDone ends a proposal. failed asks the next tick to sweep again (a
// leader that cannot accept a proposal yet, during a leadership change); more
// is a gateway the group still lists, which the next sweep judges again.
type proposalDone struct {
	gatewayProposal
	failed, more bool
}

// gatewayLoop watches every peer and, on the groups this node leads, proposes
// GatewayDown for each gateway process with proof of death. A verdict or a
// completion with work left sweeps at once; the tick only notices a gained
// group and runs the periodic rescan. It holds no history beyond the
// verdicts: the dead set is recomputed from applied state, so a new leader
// derives it on gaining a group, as a RabbitMQ quorum leader re-monitors at
// state_enter(leader).
func (n *Node) gatewayLoop() {
	defer n.wg.Done()
	tick := time.NewTicker(gatewayTick)
	defer tick.Stop()
	health := gatewayHealth{self: clusterqueue.Gateway{Node: n.cfg.Peer.ID, Boot: n.boot}}
	outcomes := make(chan probeOutcome, 16)
	done := make(chan proposalDone, gatewayProposals)
	watching := map[Peer]context.CancelFunc{}
	proposing := map[gatewayProposal]bool{}
	led := map[uint64]bool{}
	changed, skipped := true, false
	var lastSweep time.Time
	sweep := func(now time.Time) {
		changed, lastSweep = false, now
		skipped = n.sweepGateways(&health, led, proposing, done, now)
	}
	for {
		select {
		case <-n.ctx.Done():
			return
		case o := <-outcomes:
			if health.record(o) {
				led = n.ledDataGroups()
				sweep(time.Now())
			}
		case p := <-done:
			delete(proposing, p.gatewayProposal)
			changed = p.failed || changed
			if !p.failed && (p.more || skipped) {
				sweep(time.Now())
			}
		case now := <-tick.C:
			n.syncWatchers(watching, outcomes)
			previous := led
			led = n.ledDataGroups()
			interval := gatewaySweepInterval
			if every := n.gatewaySweepEvery.Load(); every != 0 {
				interval = time.Duration(every)
			}
			swept := sweepDue(changed, led, previous, lastSweep, now, interval)
			if swept {
				sweep(now)
			}
			if n.observeGatewayRound != nil {
				n.observeGatewayRound(swept)
			}
		}
	}
}

// syncWatchers runs one watcher per peer in the view and stops the watchers
// of peers that left it.
func (n *Node) syncWatchers(watching map[Peer]context.CancelFunc, outcomes chan<- probeOutcome) {
	client := n.peerClient()
	want := map[Peer]bool{}
	if client != nil {
		for _, peer := range n.view().Nodes {
			if peer.ID != n.cfg.Peer.ID && peer.Address != "" {
				want[peer] = true
			}
		}
	}
	for peer, stop := range watching {
		if !want[peer] {
			stop()
			delete(watching, peer)
		}
	}
	for peer := range want {
		if watching[peer] != nil {
			continue
		}
		ctx, stop := context.WithCancel(n.ctx)
		watching[peer] = stop
		n.wg.Add(1)
		go n.watchPeer(ctx, client, peer, outcomes)
	}
}

// watchPeer holds one verified stream to peer at a time and reports what each
// dial and each stream's end proved. A stream that this side ends (its
// silence deadline) proves nothing: it redials at once. One the peer's side
// ends is checked by dialing its endpoint (rule W): a refusal is the verdict
// on the stream's boot; a connect means the process lives (a handler that
// returned or panicked, a missed write deadline, a reset), and the redial
// verifies the same boot again.
//
//nolint:gocyclo // One loop owns a peer's dial, stream and rule W verdict state; splitting it scatters that state.
func (n *Node) watchPeer(ctx context.Context, client *clusterwire.Client, peer Peer, outcomes chan<- probeOutcome) {
	defer n.wg.Done()
	report := func(o probeOutcome) bool {
		select {
		case outcomes <- o:
			return true
		case <-ctx.Done():
			return false
		}
	}
	var pause time.Duration
	var lostAlive uint64 // the boot of a stream lost while its endpoint accepted
	for {
		if pause > 0 {
			select {
			case <-time.After(pause):
			case <-ctx.Done():
				return
			}
		}
		stream, err := client.Watch(ctx, peer.Address)
		if ctx.Err() != nil {
			if stream != nil {
				stream.Close()
			}
			return
		}
		if err != nil {
			o := classifyProbe(peer.ID, nil, err)
			pause = gatewayRedialInterval
			if timedOut(err) {
				pause = gatewayRedialBackoff
			}
			if !report(o) {
				return
			}
			continue
		}
		o := classifyProbe(peer.ID, stream.Status, nil)
		if o.boot == 0 {
			stream.Close()
			pause = gatewayRedialInterval
			if !report(o) {
				return
			}
			continue
		}
		if lostAlive != 0 && lostAlive == o.boot {
			n.watchLostAlive.Add(1)
		}
		lostAlive = 0
		if !report(o) {
			stream.Close()
			return
		}
		pause = 0
		if lost, _ := stream.Wait(); !lost || ctx.Err() != nil {
			continue
		}
		if refusedBurst(ctx, stream.Remote) {
			pause = gatewayRedialInterval
			if !report(probeOutcome{node: peer.ID, refused: true, lost: true}) {
				return
			}
			continue
		}
		lostAlive = o.boot
	}
}

func timedOut(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout()
}

// refusedBurst dials a lost stream's endpoint up to len(gatewayRefusalBurst)
// times and reports whether one was refused.
func refusedBurst(ctx context.Context, remote string) bool {
	if remote == "" {
		return false
	}
	dialer := net.Dialer{Timeout: gatewayDialTimeout}
	start := time.Now()
	for _, at := range gatewayRefusalBurst {
		select {
		case <-time.After(time.Until(start.Add(at))):
		case <-ctx.Done():
			return false
		}
		conn, err := dialer.DialContext(ctx, "tcp", remote)
		if err == nil {
			_ = conn.Close()
			continue
		}
		if refused(err) {
			return true
		}
	}
	return false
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
// makes one that applies as a no-op. It reports whether it skipped a dead
// gateway because the proposals in flight were at their cap.
func (n *Node) sweepGateways(health *gatewayHealth, led map[uint64]bool, proposing map[gatewayProposal]bool,
	done chan<- proposalDone, now time.Time) (skipped bool) {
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
			if !health.dead(gateway) || proposing[p] {
				continue
			}
			if len(proposing) >= gatewayProposals {
				skipped = true
				continue
			}
			proposing[p] = true
			n.wg.Add(1)
			go n.proposeGatewayDown(g, p, now, done)
		}
	}
	return skipped
}

// proposeGatewayDown proposes one GatewayDown, which releases at most a batch
// of sessions, and reports whether the group still lists the gateway. The
// loop decides from the verdicts current then whether to propose again, so a
// gateway whose verdict was withdrawn is released no more.
func (n *Node) proposeGatewayDown(g *clusterraft.Group, p gatewayProposal, now time.Time, done chan<- proposalDone) {
	defer n.wg.Done()
	result := proposalDone{gatewayProposal: p}
	defer func() { done <- result }()
	ctx, cancel := context.WithTimeout(n.ctx, time.Second)
	_, err := g.Propose(ctx, n.cfg.GatewayDownCommand(p.gateway.Node, p.gateway.Boot, now))
	cancel()
	if err != nil {
		result.failed = true
		return
	}
	_ = g.ObserveMachine(func(m clusterraft.Machine) {
		if gm, ok := m.(gatewayMachine); ok {
			for _, gateway := range gm.Gateways(nil) {
				result.more = result.more || gateway == p.gateway
			}
		}
	})
}
