package cluster

import (
	"context"
	"errors"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
)

const (
	// maintainTick paces membership reconciliation, local group opens and
	// retirements, and leadership balancing.
	maintainTick = 250 * time.Millisecond
	// catalogReadInterval paces a node's reads of the catalog from its
	// peers, which is how a node outside the catalog voters learns a view.
	catalogReadInterval = time.Second
)

func (n *Node) maintain() {
	defer n.wg.Done()
	every, readEvery := maintainTick, catalogReadInterval
	if n.cfg.maintainEvery != 0 {
		every = n.cfg.maintainEvery
	}
	if n.cfg.catalogReadEvery != 0 {
		readEvery = n.cfg.catalogReadEvery
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	completed := make(chan uint64, 8)
	working := map[uint64]bool{}
	lastExpiry := map[uint64]time.Time{}
	var nextRead time.Time
	for {
		select {
		case <-n.ctx.Done():
			return
		case id := <-completed:
			delete(working, id)
		case now := <-tick.C:
			if !now.Before(nextRead) {
				n.syncCatalog()
				nextRead = now.Add(readEvery)
			}
			n.adjustLocal()
			n.groupsMu.RLock()
			for id, g := range n.groups {
				st := g.Status()
				if timers := n.expiry[id]; timers != nil {
					timers.lead(st.Leader == n.cfg.Peer.ID)
				}
				if len(working) >= cap(completed) || working[id] || st.Leader != n.cfg.Peer.ID {
					continue
				}
				working[id] = true
				expire := id != catalogID && id != authGroupID && id != mqttGroupID && n.cfg.ExpiryCommand != nil && now.Sub(lastExpiry[id]) > 5*time.Second
				if expire {
					lastExpiry[id] = now
				}
				n.wg.Add(1)
				go func() {
					defer n.wg.Done()
					defer func() {
						select {
						case completed <- id:
						case <-n.ctx.Done():
						}
					}()
					if id == authGroupID {
						n.reconcileAuth(g)
					} else if id == mqttGroupID {
						n.reconcileMQTT(g)
					} else {
						n.reconcile(id, g)
					}
					if expire {
						ctx, cancel := context.WithTimeout(n.ctx, time.Second)
						defer cancel()
						_, _ = g.Propose(ctx, n.cfg.ExpiryCommand(now))
					}
				}()
			}
			n.groupsMu.RUnlock()
		}
	}
}

func (n *Node) syncCatalog() {
	if local := n.group(catalogID); local != nil && local.Status().ConfigIndex > 0 {
		n.install(n.catalog.view())
		select {
		case <-local.Done():
		default:
			return
		}
	}

	client := n.peerClient()
	if client == nil {
		return
	}
	v := n.view()
	addresses := make([]string, 0, len(v.Catalog.Voters)+len(n.cfg.Discovery)+len(n.catalog.initial.Nodes))
	for _, id := range v.Catalog.Voters {
		addresses = append(addresses, address(v, id))
	}
	addresses = append(addresses, n.cfg.Discovery...)
	for _, peer := range n.catalog.initial.Nodes {
		addresses = append(addresses, peer.Address)
	}
	seen := make(map[string]bool, len(addresses))
	for _, p := range addresses {
		if p == "" || p == n.peerAddress() || seen[p] {
			continue
		}
		seen[p] = true
		ctx, cancel := context.WithTimeout(n.ctx, time.Second)
		raw, err := client.Membership(ctx, p, nil)
		cancel()
		if err != nil {
			continue
		}
		if v, err := decodeView(raw); err == nil {
			n.install(v)
		}
	}
	v = n.view()
	if n.enrolled(v) || address(v, n.cfg.Peer.ID) != "" {
		return
	}
	ctx, cancel := context.WithTimeout(n.ctx, 2*time.Second)
	defer cancel()
	n.catalogWrite(ctx, catalogCommand{Join: &n.cfg.Peer, Nonce: n.nonce})
}

func (n *Node) catalogWrite(ctx context.Context, cmd catalogCommand) {
	_, _ = n.catalogWriteChecked(ctx, cmd)
}

func (n *Node) catalogWriteChecked(ctx context.Context, cmd catalogCommand) (view, error) {
	raw, err := n.submit(ctx, catalogID, encodeWire(&cmd))
	if err != nil {
		return view{}, err
	}
	reply, err := decodeCatalogReply(raw)
	if err != nil {
		return view{}, err
	}
	if reply.Error != "" {
		return view{}, errors.New(reply.Error)
	}
	updated := reply.View.view()
	n.install(updated)
	return updated, nil
}

func (n *Node) adjustLocal() {
	v := n.view()
	if !n.enrolled(v) {
		return
	}
	n.ensureLocal(v, v.Catalog)
	n.ensureLocalAuth(v)
	n.ensureLocalMQTT(v)
	for _, p := range v.Placements {
		n.ensureLocal(v, p)
	}
}

func (n *Node) ensureLocal(v view, p placement) {
	me := n.cfg.Peer.ID
	wanted := contains(desiredMembers(v, p.Group), me)
	member := contains(p.Voters, me) || contains(p.Learners, me)
	g := n.group(p.Group)
	if g == nil && (wanted || member) {
		// Current voters must reopen durable state. An empty store is only
		// eligible when placement asks for a new learner.
		if !contains(p.Voters, me) {
			_ = n.openGroup(p.Group, nil)
		}
	}
	if g != nil && !wanted && !member && p.Index > 0 && p.Index >= g.Status().ConfigIndex {
		_ = n.removeLocal(p.Group, g)
	}
}

func (n *Node) removeLocal(group uint64, g *clusterraft.Group) error {
	if err := durableFile(n.retired(group), []byte{1}); err != nil {
		return err
	}
	n.groupsMu.Lock()
	delete(n.groups, group)
	timers := n.expiry[group]
	delete(n.expiry, group)
	n.groupsMu.Unlock()
	// The durable retirement marker fences the old group's records while
	// the node retains its shared journal until close.
	err := g.Close()
	timers.close()
	return err
}

// transferLeadership asks g to hand its leadership to target.
func (n *Node) transferLeadership(ctx context.Context, id uint64, g *clusterraft.Group, target uint64) {
	if observe := n.observeTransfer.Load(); observe != nil {
		(*observe)(id, target)
	}
	_ = g.TransferLeadership(ctx, target)
}

// placementReportDue reports whether the catalog's placement p of a group
// trails the group's applied configuration, which its leader then reports.
func placementReportDue(p placement, configIndex uint64) bool {
	return configIndex > p.Index
}

// PlacementsReported reports whether this node's maintenance has no placement
// report left to write: the catalog view records the applied configuration of
// every group the node leads and reconciles. A report is a catalog write, fully
// durable even on a process-durability node, and the catalog applies it only
// once its commit is journaled. Once this holds, the node writes nothing more
// to the catalog until a group's membership changes.
func (n *Node) PlacementsReported() bool {
	v := n.view()
	n.groupsMu.RLock()
	defer n.groupsMu.RUnlock()
	for id, g := range n.groups {
		if id == authGroupID || id == mqttGroupID {
			continue
		}
		if st := g.Status(); st.Leader == n.cfg.Peer.ID && placementReportDue(groupPlacement(v, id), st.ConfigIndex) {
			return false
		}
	}
	return true
}

func (n *Node) reconcile(id uint64, g *clusterraft.Group) {
	st := g.Status()
	if st.Leader != n.cfg.Peer.ID || len(st.Voters) < 1 {
		return
	}
	v := n.view()
	p := groupPlacement(v, id)
	ctx, cancel := context.WithTimeout(n.ctx, 2*time.Second)
	defer cancel()
	if placementReportDue(p, st.ConfigIndex) {
		r := placement{Group: id, Index: st.ConfigIndex, Voters: st.Voters, Learners: st.Learners}
		n.catalogWrite(ctx, catalogCommand{Report: &r})
		return
	}
	if st.ConfigIndex < p.Index {
		return
	}
	wanted := desiredMembers(v, id)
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
				n.transferLeadership(ctx, id, g, target)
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
				n.transferLeadership(ctx, id, g, target)
				return
			}
		}
		return
	}
	if id != catalogID && len(wanted) > 0 && wanted[0] != st.Leader && !v.isDraining(wanted[0]) && !n.excludedPeer(wanted[0]) && g.CaughtUp(wanted[0]) {
		n.transferLeadership(ctx, id, g, wanted[0])
	}
}
