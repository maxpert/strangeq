package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/internal/clusteradmin"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

const defaultPeerObserveTimeout = 500 * time.Millisecond

// ProtocolRange describes the inclusive peer wire protocol interval a node accepts.
type ProtocolRange struct {
	Current uint8 `json:"current"`
	Min     uint8 `json:"min"`
	Max     uint8 `json:"max"`
}

// DrainState describes whether a node is actively serving, draining leadership
// for maintenance/upgrade, or drained.
type DrainState string

const (
	DrainStateActive   DrainState = "active"
	DrainStateDraining DrainState = "draining"
	DrainStateDrained  DrainState = "drained"
)

const (
	drainCodeActive   int32 = 0
	drainCodeDraining int32 = 1
	drainCodeDrained  int32 = 2
)

// PeerVersion describes one node's live protocol, readiness, and drain metadata
// for rolling-upgrade observation.
type PeerVersion struct {
	NodeID      uint64        `json:"node_id"`
	Address     string        `json:"address,omitempty"`
	Protocol    ProtocolRange `json:"protocol"`
	Ready       bool          `json:"ready"`
	DrainState  DrainState    `json:"drain_state"`
	StorageMode string        `json:"storage_mode,omitempty"`
	// Boot identifies the answering process (Node.Gateway).
	Boot uint64 `json:"boot,omitempty"`
}

// PeerObservation is the structured per-peer result of a cluster-wide
// observation fan-out.
type PeerObservation struct {
	Peer      Peer
	Reachable bool
	Version   PeerVersion
	Err       error
}

// ProtocolRange returns the node's effective current, minimum, and maximum
// accepted peer protocol versions.
func (n *Node) ProtocolRange() ProtocolRange {
	w := peerWireConfig(n.cfg)
	minP, maxP := w.MinProtocolVersion, w.MaxProtocolVersion
	if minP == 0 && maxP == 0 {
		minP, maxP = w.ProtocolVersion, w.ProtocolVersion
	} else {
		if minP == 0 {
			minP = w.ProtocolVersion
		}
		if maxP == 0 {
			maxP = max(w.ProtocolVersion, minP)
		}
	}
	return ProtocolRange{
		Current: w.ProtocolVersion,
		Min:     minP,
		Max:     maxP,
	}
}

// DrainState reports whether this node is active, draining, or drained.
func (n *Node) DrainState() DrainState {
	v := n.view()
	switch n.drainState.Load() {
	case drainCodeDraining:
		return DrainStateDraining
	case drainCodeDrained:
		if v.isDraining(n.cfg.Peer.ID) {
			return DrainStateDrained
		}
		if n.steppingDown.Load() {
			return DrainStateDraining
		}
		return DrainStateActive
	default:
		if n.steppingDown.Load() || v.isDraining(n.cfg.Peer.ID) {
			return DrainStateDraining
		}
		return DrainStateActive
	}
}

// SetDrainState updates the node's advertised drain state for rolling-upgrade
// observation.
func (n *Node) SetDrainState(state DrainState) {
	switch state {
	case DrainStateDraining:
		n.drainState.Store(drainCodeDraining)
	case DrainStateDrained:
		n.drainState.Store(drainCodeDrained)
	default:
		n.drainState.Store(drainCodeActive)
	}
}

// PeerVersion returns this node's live version, protocol interval, readiness,
// and drain state.
func (n *Node) PeerVersion() PeerVersion {
	_, mode, _ := n.storageIdentity()
	return PeerVersion{
		NodeID:      n.cfg.Peer.ID,
		Address:     n.peerAddress(),
		Protocol:    n.ProtocolRange(),
		Ready:       n.Ready() == nil,
		DrainState:  n.DrainState(),
		StorageMode: mode,
		Boot:        n.boot,
	}
}

// PeerStatus serves the authenticated peer status endpoint for cluster-wide
// observation and rolling-upgrade checks.
func (n *Node) PeerStatus(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return json.Marshal(n.PeerVersion())
}

// ObservePeers fans out live status queries to all peers in the current catalog
// view with a bounded per-peer timeout.
func (n *Node) ObservePeers(ctx context.Context) []PeerObservation {
	return n.observePeersWithTimeout(ctx, n.view().Nodes, defaultPeerObserveTimeout)
}

func (n *Node) observePeersWithTimeout(ctx context.Context, peers []Peer, timeout time.Duration) []PeerObservation {
	results := make([]PeerObservation, len(peers))
	client := n.peerClient()
	var wg sync.WaitGroup
	for i, peer := range peers {
		results[i].Peer = peer
		if peer.ID == n.cfg.Peer.ID {
			results[i].Reachable = true
			results[i].Version = n.PeerVersion()
			continue
		}
		if client == nil || peer.Address == "" {
			continue
		}
		wg.Add(1)
		go func(idx int, p Peer) {
			defer wg.Done()
			peerCtx, cancel := n.observeBound(ctx, p, timeout)
			defer cancel()
			raw, err := client.Status(peerCtx, p.Address)
			if err != nil {
				results[idx].Err = err
				return
			}
			var pv PeerVersion
			if err := json.Unmarshal(raw, &pv); err != nil {
				results[idx].Err = err
				return
			}
			results[idx].Reachable = true
			results[idx].Version = pv
		}(i, peer)
	}
	wg.Wait()
	return results
}

// observeBound bounds one peer's status query by timeout, so an unreachable
// peer cannot hold up the fan-out. observeDeadline, when set, replaces the
// bound in tests.
func (n *Node) observeBound(ctx context.Context, peer Peer, timeout time.Duration) (context.Context, context.CancelFunc) {
	if n.observeDeadline != nil {
		return n.observeDeadline(ctx, peer)
	}
	return context.WithTimeout(ctx, timeout)
}

func nodeStateFromDrain(state DrainState) string {
	switch state {
	case DrainStateDraining:
		return "draining"
	case DrainStateDrained:
		return "drained"
	default:
		return "running"
	}
}

func formatPeerVersionDetail(pv PeerVersion) string {
	drain := pv.DrainState
	if drain == "" {
		drain = DrainStateActive
	}
	return fmt.Sprintf("protocol=%d [%d..%d] drain=%s", pv.Protocol.Current, pv.Protocol.Min, pv.Protocol.Max, drain)
}

// Observe exposes one broker's local catalog and Raft observations together
// with live peer status fan-out when peer transport is active. Unreachable
// peers are reported as "unreachable" without blocking the observation.
func (n *Node) Observe(ctx context.Context) (clusteradmin.Status, error) {
	if err := ctx.Err(); err != nil {
		return clusteradmin.Status{}, err
	}
	view := n.view()
	observer := strconv.FormatUint(n.cfg.Peer.ID, 10)
	peerObs := n.observePeersWithTimeout(ctx, view.Nodes, defaultPeerObserveTimeout)
	if err := ctx.Err(); err != nil {
		return clusteradmin.Status{}, err
	}
	report := clusteradmin.Status{
		ClusterID: n.cfg.ClusterID,
		Observer:  observer,
		Nodes:     make([]clusteradmin.Node, 0, len(view.Nodes)),
	}
	client := n.peerClient()
	for _, obs := range peerObs {
		peer := obs.Peer
		node := clusteradmin.Node{
			ID:      strconv.FormatUint(peer.ID, 10),
			Address: peer.Address,
			State:   "unknown",
		}
		switch {
		case obs.Reachable:
			ready := obs.Version.Ready
			node.Ready = &ready
			node.State = nodeStateFromDrain(obs.Version.DrainState)
			if view.isDraining(peer.ID) && node.State == "running" {
				node.State = "draining"
			}
			node.Detail = formatPeerVersionDetail(obs.Version)
		case peer.ID != n.cfg.Peer.ID && client != nil && peer.Address != "" && obs.Err != nil:
			if strings.Contains(obs.Err.Error(), "HTTP status 404") {
				// Peer authenticated cleanly but does not serve /status yet.
				node.State = "running"
				if view.isDraining(peer.ID) {
					node.State = "draining"
				}
				node.Detail = "status endpoint unsupported"
			} else {
				node.State = "unreachable"
				node.Detail = obs.Err.Error()
			}
		default:
			if view.isDraining(peer.ID) {
				node.State = "draining"
			}
		}
		report.Nodes = append(report.Nodes, node)
	}

	n.groupsMu.RLock()
	groups := make([]*clusterraft.Group, 0, len(n.groups))
	for _, group := range n.groups {
		groups = append(groups, group)
	}
	n.groupsMu.RUnlock()
	report.Groups = make([]clusteradmin.Group, 0, len(groups))
	for _, group := range groups {
		if err := ctx.Err(); err != nil {
			return clusteradmin.Status{}, err
		}
		report.Groups = append(report.Groups, observedGroup(observer, group.Status()))
	}
	slices.SortFunc(report.Groups, func(a, b clusteradmin.Group) int {
		if a.Catalog != b.Catalog {
			if a.Catalog {
				return -1
			}
			return 1
		}
		return compareNodeID(a.ID, b.ID)
	})
	report.ObservedAt = time.Now().UTC()
	return report, nil
}

func compareNodeID(a, b string) int {
	if len(a) != len(b) {
		return len(a) - len(b)
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func observedGroup(observer string, status clusterraft.Status) clusteradmin.Group {
	group := clusteradmin.Group{
		ID:          strconv.FormatUint(status.GroupID, 10),
		Catalog:     status.GroupID == catalogID,
		Observer:    observer,
		Term:        strconv.FormatUint(status.Term, 10),
		Voters:      decimalIDs(status.Voters),
		Learners:    decimalIDs(status.Learners),
		Commit:      strconv.FormatUint(status.Commit, 10),
		Applied:     strconv.FormatUint(status.Applied, 10),
		ConfigIndex: strconv.FormatUint(status.ConfigIndex, 10),
	}
	if len(status.Voters) > 0 {
		group.Quorum = len(status.Voters)/2 + 1
	}
	if status.Leader != 0 {
		group.Leader = strconv.FormatUint(status.Leader, 10)
	}
	if status.Progress != nil {
		active := 0
		for _, voter := range status.Voters {
			if voter == status.ID || status.Progress[voter].RecentActive {
				active++
			}
		}
		group.ActiveVoters = &active
	}
	return group
}

func decimalIDs(ids []uint64) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = strconv.FormatUint(id, 10)
	}
	return out
}
