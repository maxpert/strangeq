package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/maxpert/amqp-go/internal/clusteradmin"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

const (
	ActionDrainForUpgrade = "drain_for_upgrade"
	ActionUndrain         = "undrain"
	ActionRemoveNode      = "remove_node"
	ActionBalanceLeaders  = "balance_leaders"
)

const (
	BlockerUnknownNode           = "unknown_node"
	BlockerNodeAlreadyDraining   = "node_already_draining"
	BlockerNodeNotDraining       = "node_not_draining"
	BlockerQuorumRequired        = "quorum_required"
	BlockerLearnerCatchingUp     = "learner_catching_up"
	BlockerLastNode              = "last_node"
	BlockerIncompleteObservation = "incomplete_observation"
)

var (
	ErrPlanDigestMismatch = errors.New("plan digest mismatch")
	ErrPlanBlocked        = errors.New("cluster operation blocked by preflight checks")
	ErrInvalidOperation   = errors.New("invalid cluster operation")
)

const (
	drainHandoffPollInterval = 50 * time.Millisecond
	drainHandoffTimeout      = 5 * time.Second
	transferStepTimeout      = time.Second
)

// PlanRequest requests a quorum-safety preflight plan for a cluster operation.
type PlanRequest struct {
	Action string `json:"action"`
	NodeID string `json:"node_id,omitempty"`
}

// PlanBlocker is a machine-readable preflight check failure.
type PlanBlocker struct {
	Code    string `json:"code"`
	GroupID string `json:"group_id,omitempty"`
	Detail  string `json:"detail"`
}

// PlanResponse is the deterministic preflight report for a cluster operation.
type PlanResponse struct {
	PlanID          string        `json:"plan_id"`
	PlanDigest      string        `json:"plan_digest"`
	Action          string        `json:"action"`
	NodeID          string        `json:"node_id,omitempty"`
	Epoch           uint64        `json:"epoch"`
	Ready           bool          `json:"ready"`
	SafeToRestart   bool          `json:"safe_to_restart"`
	LeadershipCount int           `json:"leadership_count"`
	Blockers        []PlanBlocker `json:"blockers"`
	GeneratedAt     time.Time     `json:"generated_at"`
}

// ExecRequest executes a previously planned cluster operation after verifying
// its PlanDigest against the live cluster state.
type ExecRequest struct {
	Action     string `json:"action"`
	NodeID     string `json:"node_id,omitempty"`
	PlanID     string `json:"plan_id,omitempty"`
	PlanDigest string `json:"plan_digest"`
}

// OperationResult summarizes the outcome of ExecuteOperation.
type OperationResult struct {
	Action             string    `json:"action"`
	NodeID             string    `json:"node_id,omitempty"`
	PlanID             string    `json:"plan_id,omitempty"`
	PlanDigest         string    `json:"plan_digest"`
	Status             string    `json:"status"`
	Epoch              uint64    `json:"epoch"`
	SafeToRestart      bool      `json:"safe_to_restart"`
	TransferredGroups  []string  `json:"transferred_groups,omitempty"`
	RemainingLedGroups []string  `json:"remaining_led_groups,omitempty"`
	CompletedAt        time.Time `json:"completed_at"`
}

// ValidClusterAction reports whether action is a supported cluster operation.
func ValidClusterAction(action string) bool {
	switch action {
	case ActionDrainForUpgrade, ActionUndrain, ActionRemoveNode, ActionBalanceLeaders:
		return true
	default:
		return false
	}
}

// PlanOperation inspects live cluster observations across all Raft groups and
// returns a deterministic preflight plan with machine-readable blockers.
func (n *Node) PlanOperation(ctx context.Context, req PlanRequest) (PlanResponse, error) {
	if err := ctx.Err(); err != nil {
		return PlanResponse{}, err
	}
	if !ValidClusterAction(req.Action) {
		return PlanResponse{}, fmt.Errorf("%w: unsupported action %q", ErrInvalidOperation, req.Action)
	}
	status, err := n.Observe(ctx)
	if err != nil {
		return PlanResponse{}, err
	}
	return planFromObservation(n.view(), status, req), nil
}

func parseCanonicalNodeID(raw string) (uint64, bool) {
	parsed, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || parsed == 0 || strconv.FormatUint(parsed, 10) != raw {
		return 0, false
	}
	return parsed, true
}

func missingObservedGroups(v view, observed map[string]bool, targetID uint64) []string {
	var missing []string
	if contains(v.Catalog.Voters, targetID) || contains(v.Catalog.Learners, targetID) {
		gid := v.Catalog.Group
		if gid == 0 {
			gid = catalogID
		}
		idStr := strconv.FormatUint(gid, 10)
		if !observed[idStr] {
			missing = append(missing, idStr)
		}
	}
	for _, p := range v.Placements {
		if !contains(p.Voters, targetID) && !contains(p.Learners, targetID) {
			continue
		}
		idStr := strconv.FormatUint(p.Group, 10)
		if !observed[idStr] {
			missing = append(missing, idStr)
		}
	}
	return missing
}

func planFromObservation(v view, status clusteradmin.Status, req PlanRequest) PlanResponse {
	blockers := make([]PlanBlocker, 0)
	nodeState := make(map[string]string, len(status.Nodes))
	for _, nd := range status.Nodes {
		nodeState[nd.ID] = nd.State
	}
	observedGroups := make(map[string]bool, len(status.Groups))
	for _, g := range status.Groups {
		observedGroups[g.ID] = true
	}

	var targetID uint64
	var known bool
	if req.Action != ActionBalanceLeaders {
		if parsed, ok := parseCanonicalNodeID(req.NodeID); ok {
			targetID = parsed
			_, known = lookupPeer(v, targetID)
		}
		if !known {
			blockers = append(blockers, PlanBlocker{
				Code:   BlockerUnknownNode,
				Detail: fmt.Sprintf("node %q is not an active cluster member", req.NodeID),
			})
		}
	}

	leadershipCount := 0
	if known {
		for _, g := range status.Groups {
			if g.Leader == req.NodeID {
				leadershipCount++
			}
		}
	}

	hasSafetyBlocker := false
	switch req.Action {
	case ActionDrainForUpgrade:
		if known {
			if v.isDraining(targetID) || nodeState[req.NodeID] == "draining" || nodeState[req.NodeID] == "drained" {
				blockers = append(blockers, PlanBlocker{
					Code:   BlockerNodeAlreadyDraining,
					Detail: fmt.Sprintf("node %s is already draining", req.NodeID),
				})
			}
			for _, gid := range missingObservedGroups(v, observedGroups, targetID) {
				hasSafetyBlocker = true
				blockers = append(blockers, PlanBlocker{
					Code:    BlockerIncompleteObservation,
					GroupID: gid,
					Detail:  fmt.Sprintf("group %s includes node %s but is not observed locally", gid, req.NodeID),
				})
			}
			for _, g := range status.Groups {
				if len(g.Learners) > 0 {
					hasSafetyBlocker = true
					blockers = append(blockers, PlanBlocker{
						Code:    BlockerLearnerCatchingUp,
						GroupID: g.ID,
						Detail:  fmt.Sprintf("group %s has learner(s) catching up", g.ID),
					})
				}
				if slices.Contains(g.Voters, req.NodeID) {
					remaining := remainingHealthyVoters(v, g, req.NodeID, nodeState, true)
					quorum := g.Quorum
					if quorum == 0 && len(g.Voters) > 0 {
						quorum = len(g.Voters)/2 + 1
					}
					if remaining < quorum {
						hasSafetyBlocker = true
						blockers = append(blockers, PlanBlocker{
							Code:    BlockerQuorumRequired,
							GroupID: g.ID,
							Detail:  fmt.Sprintf("group %s requires quorum %d; draining node %s would leave %d available non-draining voter(s)", g.ID, quorum, req.NodeID, remaining),
						})
					}
				}
			}
		}
	case ActionUndrain:
		if known && !v.isDraining(targetID) && nodeState[req.NodeID] != "draining" && nodeState[req.NodeID] != "drained" {
			blockers = append(blockers, PlanBlocker{
				Code:   BlockerNodeNotDraining,
				Detail: fmt.Sprintf("node %s is not currently draining", req.NodeID),
			})
		}
	case ActionRemoveNode:
		if known {
			if len(v.Nodes) <= 1 {
				blockers = append(blockers, PlanBlocker{
					Code:   BlockerLastNode,
					Detail: "cannot remove the last remaining node in the cluster",
				})
			}
			for _, gid := range missingObservedGroups(v, observedGroups, targetID) {
				hasSafetyBlocker = true
				blockers = append(blockers, PlanBlocker{
					Code:    BlockerIncompleteObservation,
					GroupID: gid,
					Detail:  fmt.Sprintf("group %s includes node %s but is not observed locally", gid, req.NodeID),
				})
			}
			for _, g := range status.Groups {
				if len(g.Learners) > 0 {
					hasSafetyBlocker = true
					blockers = append(blockers, PlanBlocker{
						Code:    BlockerLearnerCatchingUp,
						GroupID: g.ID,
						Detail:  fmt.Sprintf("group %s has learner(s) catching up", g.ID),
					})
				}
				if slices.Contains(g.Voters, req.NodeID) {
					remaining := remainingHealthyVoters(v, g, req.NodeID, nodeState, false)
					quorum := g.Quorum
					if quorum == 0 && len(g.Voters) > 0 {
						quorum = len(g.Voters)/2 + 1
					}
					if remaining < quorum {
						hasSafetyBlocker = true
						blockers = append(blockers, PlanBlocker{
							Code:    BlockerQuorumRequired,
							GroupID: g.ID,
							Detail:  fmt.Sprintf("group %s requires quorum %d; removing node %s would leave %d available voter(s)", g.ID, quorum, req.NodeID, remaining),
						})
					}
				}
			}
		}
	case ActionBalanceLeaders:
		for _, g := range status.Groups {
			if len(g.Learners) > 0 {
				hasSafetyBlocker = true
				blockers = append(blockers, PlanBlocker{
					Code:    BlockerLearnerCatchingUp,
					GroupID: g.ID,
					Detail:  fmt.Sprintf("group %s has learner(s) catching up", g.ID),
				})
			}
		}
	}

	digest := computePlanDigest(v, req, blockers)
	safeToRestart := false
	if req.Action == ActionDrainForUpgrade && known && v.isDraining(targetID) && leadershipCount == 0 && !hasSafetyBlocker {
		safeToRestart = true
	}

	return PlanResponse{
		PlanID:          "plan-" + digest[:12],
		PlanDigest:      digest,
		Action:          req.Action,
		NodeID:          req.NodeID,
		Epoch:           v.Epoch,
		Ready:           len(blockers) == 0,
		SafeToRestart:   safeToRestart,
		LeadershipCount: leadershipCount,
		Blockers:        blockers,
		GeneratedAt:     time.Now().UTC(),
	}
}

func remainingHealthyVoters(v view, g clusteradmin.Group, targetNodeID string, nodeState map[string]string, excludeDraining bool) int {
	peerHealthy := 0
	for _, voter := range g.Voters {
		if voter == targetNodeID {
			continue
		}
		st := nodeState[voter]
		if st == "unreachable" || st == "stopped" {
			continue
		}
		if excludeDraining {
			if id, err := strconv.ParseUint(voter, 10, 64); err == nil && v.isDraining(id) {
				continue
			}
			if st == "draining" || st == "drained" {
				continue
			}
		}
		peerHealthy++
	}
	if g.ActiveVoters != nil {
		activeExcludingTarget := *g.ActiveVoters
		targetSt := nodeState[targetNodeID]
		if targetSt != "unreachable" && targetSt != "stopped" {
			activeExcludingTarget--
		}
		if activeExcludingTarget < 0 {
			activeExcludingTarget = 0
		}
		if activeExcludingTarget < peerHealthy {
			return activeExcludingTarget
		}
	}
	return peerHealthy
}

func computePlanDigest(v view, req PlanRequest, blockers []PlanBlocker) string {
	var b strings.Builder
	b.WriteString(v.Cluster)
	b.WriteByte('|')
	b.WriteString(strconv.FormatUint(v.Epoch, 10))
	b.WriteByte('|')
	b.WriteString(req.Action)
	b.WriteByte('|')
	b.WriteString(req.NodeID)
	b.WriteByte('|')
	for i, id := range v.Draining {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatUint(id, 10))
	}
	b.WriteByte('|')
	if len(v.Retired) > 0 {
		retiredIDs := make([]uint64, 0, len(v.Retired))
		for id := range v.Retired {
			retiredIDs = append(retiredIDs, id)
		}
		slices.Sort(retiredIDs)
		for i, id := range retiredIDs {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.FormatUint(id, 10))
		}
	}
	b.WriteByte('|')
	for i, bl := range blockers {
		if i > 0 {
			b.WriteByte(';')
		}
		b.WriteString(bl.Code)
		b.WriteByte(':')
		b.WriteString(bl.GroupID)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

// ExecuteOperation verifies the provided PlanDigest against a fresh preflight
// check and executes the requested cluster operation.
func (n *Node) ExecuteOperation(ctx context.Context, req ExecRequest) (OperationResult, error) {
	if err := ctx.Err(); err != nil {
		return OperationResult{}, err
	}
	plan, err := n.PlanOperation(ctx, PlanRequest{Action: req.Action, NodeID: req.NodeID})
	if err != nil {
		return OperationResult{}, err
	}
	if req.PlanDigest == "" || req.PlanDigest != plan.PlanDigest {
		return OperationResult{}, fmt.Errorf("%w: expected %s, got %s", ErrPlanDigestMismatch, plan.PlanDigest, req.PlanDigest)
	}
	if !plan.Ready {
		return OperationResult{}, fmt.Errorf("%w: %s", ErrPlanBlocked, plan.Blockers[0].Code)
	}

	res := OperationResult{
		Action:     req.Action,
		NodeID:     req.NodeID,
		PlanID:     plan.PlanID,
		PlanDigest: plan.PlanDigest,
		Status:     "completed",
	}

	switch req.Action {
	case ActionDrainForUpgrade:
		targetID, ok := parseCanonicalNodeID(req.NodeID)
		if !ok {
			return OperationResult{}, fmt.Errorf("%w: invalid node_id %q", ErrInvalidOperation, req.NodeID)
		}
		updated, err := n.catalogWriteChecked(ctx, catalogCommand{DrainNode: targetID})
		if err != nil {
			return OperationResult{}, err
		}
		if targetID == n.cfg.Peer.ID {
			n.SetDrainState(DrainStateDraining)
		}
		transferred, remaining := n.evacuateLeadership(ctx, updated, targetID)
		if targetID == n.cfg.Peer.ID && len(remaining) == 0 {
			n.SetDrainState(DrainStateDrained)
		}
		res.Epoch = n.view().Epoch
		res.TransferredGroups = transferred
		res.RemainingLedGroups = remaining
		res.SafeToRestart = len(remaining) == 0
	case ActionUndrain:
		targetID, ok := parseCanonicalNodeID(req.NodeID)
		if !ok {
			return OperationResult{}, fmt.Errorf("%w: invalid node_id %q", ErrInvalidOperation, req.NodeID)
		}
		if _, err := n.catalogWriteChecked(ctx, catalogCommand{UndrainNode: targetID}); err != nil {
			return OperationResult{}, err
		}
		if targetID == n.cfg.Peer.ID {
			n.SetDrainState(DrainStateActive)
		}
		res.Epoch = n.view().Epoch
		res.SafeToRestart = false
	case ActionRemoveNode:
		targetID, ok := parseCanonicalNodeID(req.NodeID)
		if !ok {
			return OperationResult{}, fmt.Errorf("%w: invalid node_id %q", ErrInvalidOperation, req.NodeID)
		}
		if _, err := n.catalogWriteChecked(ctx, catalogCommand{RemoveNode: targetID}); err != nil {
			return OperationResult{}, err
		}
		res.Epoch = n.view().Epoch
		res.SafeToRestart = false
	case ActionBalanceLeaders:
		transferred := n.balanceLocalLeaders(ctx, n.view())
		res.Epoch = n.view().Epoch
		res.TransferredGroups = transferred
		res.SafeToRestart = false
	default:
		return OperationResult{}, fmt.Errorf("%w: unsupported action %q", ErrInvalidOperation, req.Action)
	}

	res.CompletedAt = time.Now().UTC()
	return res, nil
}

func (n *Node) evacuateLeadership(ctx context.Context, v view, targetID uint64) (transferred []string, remaining []string) {
	transferredSet := make(map[uint64]bool)

	if targetID == n.cfg.Peer.ID {
		n.groupsMu.RLock()
		groups := make([]struct {
			id uint64
			g  *clusterraft.Group
		}, 0, len(n.groups))
		for id, g := range n.groups {
			groups = append(groups, struct {
				id uint64
				g  *clusterraft.Group
			}{id: id, g: g})
		}
		n.groupsMu.RUnlock()

		// Transfer data shards first, then the catalog group last so catalog
		// writes remain uninterrupted during shard handoffs.
		slices.SortFunc(groups, func(a, b struct {
			id uint64
			g  *clusterraft.Group
		}) int {
			if a.id == catalogID && b.id != catalogID {
				return 1
			}
			if b.id == catalogID && a.id != catalogID {
				return -1
			}
			return compareID(a.id, b.id)
		})

		for _, item := range groups {
			st := item.g.Status()
			if st.Leader != targetID {
				continue
			}
			wanted := desiredMembers(v, item.id)
			candidates := make([]uint64, 0, len(st.Voters))
			for _, id := range wanted {
				if id != targetID && contains(st.Voters, id) && !v.isDraining(id) && !n.excludedPeer(id) {
					candidates = append(candidates, id)
				}
			}
			for _, id := range st.Voters {
				if id != targetID && !contains(candidates, id) && !v.isDraining(id) && !n.excludedPeer(id) {
					candidates = append(candidates, id)
				}
			}
			for _, transferee := range candidates {
				if !item.g.CaughtUp(transferee) {
					continue
				}
				stepCtx, cancel := context.WithTimeout(ctx, transferStepTimeout)
				err := item.g.TransferLeadership(stepCtx, transferee)
				cancel()
				if err == nil {
					transferredSet[item.id] = true
					break
				}
			}
		}
	}

	deadline := time.Now().Add(drainHandoffTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}

	for {
		remaining = n.groupsLedBy(targetID)
		if len(remaining) == 0 || time.Now().After(deadline) || ctx.Err() != nil {
			break
		}
		timer := time.NewTimer(drainHandoffPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}

	if len(transferredSet) > 0 {
		ids := make([]uint64, 0, len(transferredSet))
		for id := range transferredSet {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		transferred = make([]string, len(ids))
		for i, id := range ids {
			transferred[i] = strconv.FormatUint(id, 10)
		}
	}
	return transferred, remaining
}

func (n *Node) groupsLedBy(targetID uint64) []string {
	n.groupsMu.RLock()
	defer n.groupsMu.RUnlock()
	var led []uint64
	for id, g := range n.groups {
		if g.Status().Leader == targetID {
			led = append(led, id)
		}
	}
	if len(led) == 0 {
		return nil
	}
	slices.Sort(led)
	out := make([]string, len(led))
	for i, id := range led {
		out[i] = strconv.FormatUint(id, 10)
	}
	return out
}

func (n *Node) balanceLocalLeaders(ctx context.Context, v view) []string {
	n.groupsMu.RLock()
	groups := make([]struct {
		id uint64
		g  *clusterraft.Group
	}, 0, len(n.groups))
	for id, g := range n.groups {
		if id != catalogID && id != authGroupID && id != mqttGroupID {
			groups = append(groups, struct {
				id uint64
				g  *clusterraft.Group
			}{id: id, g: g})
		}
	}
	n.groupsMu.RUnlock()

	slices.SortFunc(groups, func(a, b struct {
		id uint64
		g  *clusterraft.Group
	}) int {
		return compareID(a.id, b.id)
	})

	var transferred []string
	for _, item := range groups {
		st := item.g.Status()
		if st.Leader != n.cfg.Peer.ID {
			continue
		}
		wanted := desiredMembers(v, item.id)
		if len(wanted) == 0 {
			continue
		}
		preferred := wanted[0]
		if preferred == n.cfg.Peer.ID || !contains(st.Voters, preferred) || v.isDraining(preferred) || n.excludedPeer(preferred) || !item.g.CaughtUp(preferred) {
			continue
		}
		stepCtx, cancel := context.WithTimeout(ctx, transferStepTimeout)
		err := item.g.TransferLeadership(stepCtx, preferred)
		cancel()
		if err == nil {
			transferred = append(transferred, strconv.FormatUint(item.id, 10))
		}
	}
	return transferred
}
