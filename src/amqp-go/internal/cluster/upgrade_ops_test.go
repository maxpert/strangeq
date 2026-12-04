package cluster

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusteradmin"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

func TestCatalogDrainUndrainAndPreferredLeader(t *testing.T) {
	peers := []Peer{{1, "127.0.0.1:21001"}, {2, "127.0.0.1:21002"}, {3, "127.0.0.1:21003"}}
	c, err := newCatalog("drain-test", 8, peers)
	require.NoError(t, err)

	// Find a shard whose rank-0 preferred leader is node 1.
	var shardLedBy1 uint64
	for id := uint64(1); id <= 8; id++ {
		if desiredMembers(c.view(), id)[0] == 1 {
			shardLedBy1 = id
			break
		}
	}
	require.NotZero(t, shardLedBy1, "expected at least one shard with node 1 as preferred leader")
	require.Equal(t, uint64(1), desiredMembers(c.view(), catalogID)[0])

	// Reject unknown node and combined commands.
	require.NotEmpty(t, applyRaw(t, c, encodeWire(&catalogCommand{DrainNode: 99})).Error)
	require.NotEmpty(t, applyRaw(t, c, encodeWire(&catalogCommand{DrainNode: 1, UndrainNode: 1})).Error)

	// Drain node 1.
	beforeEpoch := c.view().Epoch
	reply := applyRaw(t, c, encodeWire(&catalogCommand{DrainNode: 1}))
	require.Empty(t, reply.Error)
	require.Equal(t, beforeEpoch+1, c.view().Epoch)
	require.Equal(t, []uint64{1}, c.view().Draining)

	// Idempotent retry does not bump epoch.
	retry := applyRaw(t, c, encodeWire(&catalogCommand{DrainNode: 1}))
	require.Empty(t, retry.Error)
	require.Equal(t, beforeEpoch+1, c.view().Epoch)

	// Preferred leader (index 0) for both shard and catalog excludes draining node 1,
	// while keeping node 1 as a voting member.
	shardDesired := desiredMembers(c.view(), shardLedBy1)
	require.Len(t, shardDesired, 3)
	require.NotEqual(t, uint64(1), shardDesired[0])
	require.True(t, contains(shardDesired, 1))

	catDesired := desiredMembers(c.view(), catalogID)
	require.Len(t, catDesired, 3)
	require.NotEqual(t, uint64(1), catDesired[0])
	require.True(t, contains(catDesired, 1))

	// Snapshot + Restore round-trip preserves Draining.
	snap, err := c.Snapshot()
	require.NoError(t, err)
	recovered, err := newCatalog("drain-test", 8, peers)
	require.NoError(t, err)
	require.NoError(t, recovered.Restore(snap))
	require.Equal(t, c.view(), recovered.view())

	// Undrain node 1 restores preferred rank-0 leadership.
	undrain := applyRaw(t, c, encodeWire(&catalogCommand{UndrainNode: 1}))
	require.Empty(t, undrain.Error)
	require.Empty(t, c.view().Draining)
	require.Equal(t, uint64(1), desiredMembers(c.view(), shardLedBy1)[0])
	require.Equal(t, uint64(1), desiredMembers(c.view(), catalogID)[0])

	// Idempotent undrain retry.
	undrainEpoch := c.view().Epoch
	require.Empty(t, applyRaw(t, c, encodeWire(&catalogCommand{UndrainNode: 1})).Error)
	require.Equal(t, undrainEpoch, c.view().Epoch)
	require.NotEmpty(t, applyRaw(t, c, encodeWire(&catalogCommand{UndrainNode: 99})).Error)
}

func TestCatalogRemoveNodeAndRetirementTombstone(t *testing.T) {
	const joinNonce = "0102030405060708090a0b0c0d0e0f10"
	const altNonce = "a1a2a3a4a5a6a7a8a9aaabacadaeaf10"
	seeds := []Peer{{1, "127.0.0.1:22001"}, {2, "127.0.0.1:22002"}, {3, "127.0.0.1:22003"}}
	c, err := newCatalog("retire-test", 4, seeds)
	require.NoError(t, err)

	peer4 := Peer{ID: 4, Address: "127.0.0.1:22004"}
	require.Empty(t, applyRaw(t, c, encodeWire(&catalogCommand{Join: &peer4, Nonce: joinNonce})).Error)
	require.Len(t, c.view().Nodes, 4)

	// Retire original seed node 3; node 4 backfills CatalogTarget.
	reply := applyRaw(t, c, encodeWire(&catalogCommand{RemoveNode: 3}))
	require.Empty(t, reply.Error)
	v := c.view()
	require.Len(t, v.Nodes, 3)
	require.True(t, v.isRetired(3))
	require.Equal(t, "", v.Retired[3])
	require.Equal(t, []uint64{1, 2, 4}, v.CatalogTarget)

	// Snapshot + Restore must succeed even while Placements/Catalog still hold retired voter 3.
	snap, err := c.Snapshot()
	require.NoError(t, err)
	recovered, err := newCatalog("retire-test", 4, seeds)
	require.NoError(t, err)
	require.NoError(t, recovered.Restore(snap))
	require.Equal(t, v, recovered.view())

	// Retired seed ID 3 cannot rejoin.
	rejoinSeed := applyRaw(t, c, encodeWire(&catalogCommand{Join: &Peer{ID: 3, Address: "127.0.0.1:22099"}, Nonce: altNonce}))
	require.Contains(t, rejoinSeed.Error, "permanently retired")

	// Retire joined node 4; its nonce is tombstoned too.
	require.Empty(t, applyRaw(t, c, encodeWire(&catalogCommand{RemoveNode: 4})).Error)
	v = c.view()
	require.True(t, v.isRetired(4))
	require.Equal(t, joinNonce, v.Retired[4])
	require.Empty(t, v.Nonces)
	require.Equal(t, []uint64{1, 2}, v.CatalogTarget)

	// Snapshot + Restore after retiring a joined node also validates cleanly.
	snap2, err := c.Snapshot()
	require.NoError(t, err)
	recovered2, err := newCatalog("retire-test", 4, seeds)
	require.NoError(t, err)
	require.NoError(t, recovered2.Restore(snap2))
	require.Equal(t, v, recovered2.view())

	// Retired joined node ID cannot rejoin, and its nonce cannot be reused by a new node ID.
	require.Contains(t, applyRaw(t, c, encodeWire(&catalogCommand{Join: &peer4, Nonce: joinNonce})).Error, "permanently retired")
	require.Contains(t, applyRaw(t, c, encodeWire(&catalogCommand{Join: &Peer{ID: 5, Address: "127.0.0.1:22005"}, Nonce: joinNonce})).Error, "permanently retired")

	// Idempotent RemoveNode on already-retired node succeeds without bumping epoch.
	epochBefore := c.view().Epoch
	require.Empty(t, applyRaw(t, c, encodeWire(&catalogCommand{RemoveNode: 4})).Error)
	require.Equal(t, epochBefore, c.view().Epoch)

	// Cannot remove the last remaining node.
	require.Empty(t, applyRaw(t, c, encodeWire(&catalogCommand{RemoveNode: 2})).Error)
	require.Contains(t, applyRaw(t, c, encodeWire(&catalogCommand{RemoveNode: 1})).Error, "last node")
}

func TestPlanOperationPreflightBlockers(t *testing.T) {
	intPtr := func(n int) *int { return &n }
	baseView := view{
		Cluster: "preflight-test",
		Shards:  2,
		Epoch:   5,
		Nodes: []Peer{
			{ID: 1, Address: "127.0.0.1:23001"},
			{ID: 2, Address: "127.0.0.1:23002"},
			{ID: 3, Address: "127.0.0.1:23003"},
		},
		CatalogTarget: []uint64{1, 2, 3},
	}
	healthyStatus := clusteradmin.Status{
		ClusterID: "preflight-test",
		Nodes: []clusteradmin.Node{
			{ID: "1", State: "running"},
			{ID: "2", State: "running"},
			{ID: "3", State: "running"},
		},
		Groups: []clusteradmin.Group{
			{ID: strconv.FormatUint(catalogID, 10), Catalog: true, Leader: "1", Voters: []string{"1", "2", "3"}, ActiveVoters: intPtr(3), Quorum: 2},
			{ID: "1", Leader: "1", Voters: []string{"1", "2", "3"}, ActiveVoters: intPtr(3), Quorum: 2},
			{ID: "2", Leader: "2", Voters: []string{"1", "2", "3"}, ActiveVoters: intPtr(3), Quorum: 2},
		},
	}

	t.Run("healthy 3-node drain is ready with deterministic digest", func(t *testing.T) {
		p1 := planFromObservation(baseView, healthyStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "1"})
		p2 := planFromObservation(baseView, healthyStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "1"})
		require.True(t, p1.Ready)
		require.False(t, p1.SafeToRestart)
		require.Empty(t, p1.Blockers)
		require.Equal(t, 2, p1.LeadershipCount)
		require.Equal(t, p1.PlanDigest, p2.PlanDigest)
		require.Equal(t, p1.PlanID, p2.PlanID)

		// Epoch change invalidates digest.
		laterView := baseView
		laterView.Epoch++
		p3 := planFromObservation(laterView, healthyStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "1"})
		require.NotEqual(t, p1.PlanDigest, p3.PlanDigest)
	})

	t.Run("unreachable peer blocks drain with quorum_required", func(t *testing.T) {
		degraded := healthyStatus
		degraded.Nodes = slices.Clone(healthyStatus.Nodes)
		degraded.Nodes[2].State = "unreachable"
		degraded.Groups = slices.Clone(healthyStatus.Groups)
		degraded.Groups[0].ActiveVoters = intPtr(2)

		p := planFromObservation(baseView, degraded, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "1"})
		require.False(t, p.Ready)
		require.NotEmpty(t, p.Blockers)
		require.Equal(t, BlockerQuorumRequired, p.Blockers[0].Code)
	})

	t.Run("already draining node blocks drain and reports safe_to_restart when leading 0 groups", func(t *testing.T) {
		drainingView := baseView
		drainingView.Draining = []uint64{1}
		noLeadStatus := healthyStatus
		noLeadStatus.Nodes = slices.Clone(healthyStatus.Nodes)
		noLeadStatus.Nodes[0].State = "drained"
		noLeadStatus.Groups = slices.Clone(healthyStatus.Groups)
		noLeadStatus.Groups[0].Leader = "2"
		noLeadStatus.Groups[1].Leader = "2"

		p := planFromObservation(drainingView, noLeadStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "1"})
		require.False(t, p.Ready)
		require.True(t, p.SafeToRestart)
		require.Equal(t, 0, p.LeadershipCount)
		require.Equal(t, BlockerNodeAlreadyDraining, p.Blockers[0].Code)

		// Draining a second node while node 1 is draining blocks with quorum_required.
		p2 := planFromObservation(drainingView, noLeadStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "2"})
		require.False(t, p2.Ready)
		require.Equal(t, BlockerQuorumRequired, p2.Blockers[0].Code)

		// Undraining node 1 is ready.
		pu := planFromObservation(drainingView, noLeadStatus, PlanRequest{Action: ActionUndrain, NodeID: "1"})
		require.True(t, pu.Ready)
		require.Empty(t, pu.Blockers)
	})

	t.Run("learner catching up blocks drain and balance_leaders", func(t *testing.T) {
		learnerStatus := healthyStatus
		learnerStatus.Groups = slices.Clone(healthyStatus.Groups)
		learnerStatus.Groups[1].Learners = []string{"4"}

		p := planFromObservation(baseView, learnerStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "1"})
		require.False(t, p.Ready)
		require.Equal(t, BlockerLearnerCatchingUp, p.Blockers[0].Code)

		pb := planFromObservation(baseView, learnerStatus, PlanRequest{Action: ActionBalanceLeaders})
		require.False(t, pb.Ready)
		require.Equal(t, BlockerLearnerCatchingUp, pb.Blockers[0].Code)
	})

	t.Run("unknown node and undrain on active node", func(t *testing.T) {
		pu := planFromObservation(baseView, healthyStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "99"})
		require.False(t, pu.Ready)
		require.Equal(t, BlockerUnknownNode, pu.Blockers[0].Code)

		pa := planFromObservation(baseView, healthyStatus, PlanRequest{Action: ActionUndrain, NodeID: "1"})
		require.False(t, pa.Ready)
		require.Equal(t, BlockerNodeNotDraining, pa.Blockers[0].Code)
	})

	t.Run("non-canonical node IDs are rejected with unknown_node", func(t *testing.T) {
		for _, badID := range []string{"01", "+1", "0", " 1", ""} {
			for _, action := range []string{ActionDrainForUpgrade, ActionUndrain, ActionRemoveNode} {
				p := planFromObservation(baseView, healthyStatus, PlanRequest{Action: action, NodeID: badID})
				require.False(t, p.Ready, "action=%s node_id=%q must not be ready", action, badID)
				require.False(t, p.SafeToRestart, "action=%s node_id=%q must not be safe_to_restart", action, badID)
				require.NotEmpty(t, p.Blockers)
				require.Equal(t, BlockerUnknownNode, p.Blockers[0].Code, "action=%s node_id=%q", action, badID)
			}
			_, ok := parseCanonicalNodeID(badID)
			require.False(t, ok, "parseCanonicalNodeID(%q) should fail", badID)
		}
		id, ok := parseCanonicalNodeID("1")
		require.True(t, ok)
		require.Equal(t, uint64(1), id)
	})

	t.Run("unhosted shard in 4-node placement fails closed with incomplete_observation", func(t *testing.T) {
		fourNodeView := view{
			Cluster: "four-node-test",
			Shards:  2,
			Epoch:   9,
			Nodes: []Peer{
				{ID: 1, Address: "127.0.0.1:24001"},
				{ID: 2, Address: "127.0.0.1:24002"},
				{ID: 3, Address: "127.0.0.1:24003"},
				{ID: 4, Address: "127.0.0.1:24004"},
			},
			Catalog: placement{Group: catalogID, Voters: []uint64{1, 2, 3}},
			Placements: []placement{
				{Group: 1, Voters: []uint64{1, 2, 3}},
				{Group: 2, Voters: []uint64{2, 3, 4}},
			},
			CatalogTarget: []uint64{1, 2, 3},
		}
		// Node 1 observes catalog and shard 1, but does NOT host shard 2 (voters 2, 3, 4).
		partialStatus := clusteradmin.Status{
			ClusterID: "four-node-test",
			Observer:  "1",
			Nodes: []clusteradmin.Node{
				{ID: "1", State: "running"},
				{ID: "2", State: "running"},
				{ID: "3", State: "running"},
				{ID: "4", State: "running"},
			},
			Groups: []clusteradmin.Group{
				{ID: strconv.FormatUint(catalogID, 10), Catalog: true, Leader: "1", Voters: []string{"1", "2", "3"}, ActiveVoters: intPtr(3), Quorum: 2},
				{ID: "1", Leader: "1", Voters: []string{"1", "2", "3"}, ActiveVoters: intPtr(3), Quorum: 2},
			},
		}

		// Drain plan for node 2 must fail closed with incomplete_observation for shard 2.
		pDrain := planFromObservation(fourNodeView, partialStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "2"})
		require.False(t, pDrain.Ready)
		require.False(t, pDrain.SafeToRestart)
		require.Len(t, pDrain.Blockers, 1)
		require.Equal(t, BlockerIncompleteObservation, pDrain.Blockers[0].Code)
		require.Equal(t, "2", pDrain.Blockers[0].GroupID)

		// Even when node 2 is marked draining and leads 0 observed groups, SafeToRestart must fail closed.
		drainingFour := fourNodeView
		drainingFour.Draining = []uint64{2}
		pDraining := planFromObservation(drainingFour, partialStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "2"})
		require.False(t, pDraining.Ready)
		require.False(t, pDraining.SafeToRestart)
		hasIncomplete := false
		for _, bl := range pDraining.Blockers {
			if bl.Code == BlockerIncompleteObservation && bl.GroupID == "2" {
				hasIncomplete = true
			}
		}
		require.True(t, hasIncomplete, "expected incomplete_observation blocker for group 2, got %+v", pDraining.Blockers)

		// RemoveNode plan for node 2 must also fail closed with incomplete_observation.
		pRemove := planFromObservation(fourNodeView, partialStatus, PlanRequest{Action: ActionRemoveNode, NodeID: "2"})
		require.False(t, pRemove.Ready)
		require.Len(t, pRemove.Blockers, 1)
		require.Equal(t, BlockerIncompleteObservation, pRemove.Blockers[0].Code)
		require.Equal(t, "2", pRemove.Blockers[0].GroupID)

		// Once shard 2 is also observed, drain plan becomes ready (and SafeToRestart becomes true when draining).
		fullStatus := partialStatus
		fullStatus.Groups = append(slices.Clone(partialStatus.Groups), clusteradmin.Group{
			ID: "2", Leader: "3", Voters: []string{"2", "3", "4"}, ActiveVoters: intPtr(3), Quorum: 2,
		})
		pFull := planFromObservation(fourNodeView, fullStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "2"})
		require.True(t, pFull.Ready, "unexpected blockers: %+v", pFull.Blockers)
		pFullDraining := planFromObservation(drainingFour, fullStatus, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "2"})
		require.True(t, pFullDraining.SafeToRestart)
	})
}

func TestRemoteUndrainResetsLocalDrainState(t *testing.T) {
	seeds := []Peer{{1, "127.0.0.1:25001"}, {2, "127.0.0.1:25002"}, {3, "127.0.0.1:25003"}}
	c, err := newCatalog("remote-undrain-test", 4, seeds)
	require.NoError(t, err)

	n := &Node{
		cfg:     Config{Peer: seeds[0], Directory: t.TempDir()},
		catalog: c,
	}
	initial := c.view()
	n.current.Store(&initial)

	// Drain node 1 in catalog and mark locally drained.
	require.Empty(t, applyRaw(t, c, encodeWire(&catalogCommand{DrainNode: 1})).Error)
	n.install(c.view())
	n.SetDrainState(DrainStateDrained)
	require.Equal(t, DrainStateDrained, n.DrainState())

	// Remote undrain installs a new view without node 1 in Draining:
	// local drainState must reset back to active.
	require.Empty(t, applyRaw(t, c, encodeWire(&catalogCommand{UndrainNode: 1})).Error)
	n.install(c.view())
	require.Equal(t, DrainStateActive, n.DrainState())
	require.Equal(t, drainCodeActive, n.drainState.Load())

	// DrainState() must also refuse to report drained when the installed view
	// does not list this node in Draining.
	n.SetDrainState(DrainStateDrained)
	require.Equal(t, DrainStateActive, n.DrainState())

	// Installing a newer non-draining view also clears drainCodeDraining.
	n.SetDrainState(DrainStateDraining)
	require.Equal(t, DrainStateDraining, n.DrainState())
	require.Empty(t, applyRaw(t, c, encodeWire(&catalogCommand{DrainNode: 2})).Error)
	n.install(c.view())
	require.Equal(t, DrainStateActive, n.DrainState())
	require.Equal(t, drainCodeActive, n.drainState.Load())
}

func TestCatalogLimitsJoinAndRemoveNode(t *testing.T) {
	seeds := []Peer{{1, "127.0.0.1:26001"}, {2, "127.0.0.1:26002"}, {3, "127.0.0.1:26003"}}
	c, err := newCatalog("limits-test", 4, seeds)
	require.NoError(t, err)

	// Fill Retired up to maxNonces and verify RemoveNode rejects further retirements.
	v := c.view()
	v.Retired = make(map[uint64]string, maxNonces)
	for i := range maxNonces {
		id := uint64(10000 + i)
		v.Retired[id] = fmt.Sprintf("%032x", id)
	}
	c.current.Store(&v)
	reply := applyRaw(t, c, encodeWire(&catalogCommand{RemoveNode: 3}))
	require.Contains(t, reply.Error, "retired node limit")
	require.Len(t, c.view().Retired, maxNonces)

	// Fill Nodes up to maxPeers and verify Join rejects further enrollments.
	c2, err := newCatalog("limits-test-join", 4, seeds)
	require.NoError(t, err)
	v2 := c2.view()
	v2.Nodes = make([]Peer, maxPeers)
	for i := range maxPeers {
		id := uint64(i + 1)
		v2.Nodes[i] = Peer{ID: id, Address: fmt.Sprintf("127.0.0.1:%d", 30000+i)}
	}
	c2.current.Store(&v2)
	extra := Peer{ID: maxPeers + 1, Address: "127.0.0.1:49999"}
	joinReply := applyRaw(t, c2, encodeWire(&catalogCommand{Join: &extra, Nonce: "0102030405060708090a0b0c0d0e0f10"}))
	require.Contains(t, joinReply.Error, "cluster peer limit")
	require.Len(t, c2.view().Nodes, maxPeers)
}

func TestNodeDrainUndrainAndBalanceLeadersEndToEnd(t *testing.T) {
	token := make([]byte, 32)
	_, err := rand.Read(token)
	require.NoError(t, err)
	peers := make([]Peer, 3)
	sockets := make([]net.Listener, 3)
	for i := range peers {
		s, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		sockets[i] = s
		peers[i] = Peer{ID: uint64(i + 1), Address: s.Addr().String()}
	}
	for _, s := range sockets {
		require.NoError(t, s.Close())
	}

	dir := t.TempDir()
	cfgs := make([]Config, 3)
	for i, peer := range peers {
		cfgs[i] = Config{
			ClusterID:     "upgrade-ops-e2e",
			Peer:          peer,
			Listen:        peer.Address,
			Directory:     filepath.Join(dir, fmt.Sprint(peer.ID)),
			Seeds:         peers,
			Shards:        4,
			Token:         base64.RawURLEncoding.EncodeToString(token),
			AllowInsecure: true,
			NewMachine:    func(uint64) clusterraft.Machine { return &testMachine{} },
		}
		require.NoError(t, Initialize(cfgs[i]))
	}
	nodes := make([]*Node, 3)
	for i, cfg := range cfgs {
		n, err := Open(cfg)
		require.NoError(t, err)
		nodes[i] = n
		t.Cleanup(func() { require.NoError(t, n.Close()) })
	}
	for _, n := range nodes {
		require.Eventually(t, func() bool { return n.Ready() == nil }, 20*time.Second, 30*time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// A plan's digest binds the catalog epoch, and every leader reports its
	// group's configuration to the catalog once after the cluster forms, each
	// report a new epoch: a report that lands between a plan and its execute
	// is a plan made stale, refused as designed. Once every report has landed
	// only this test's own operations change the catalog.
	awaitPlacementsReported(t, nodes)

	// Plan drain for node 1.
	plan, err := nodes[0].PlanOperation(ctx, PlanRequest{Action: ActionDrainForUpgrade, NodeID: "1"})
	require.NoError(t, err)
	require.True(t, plan.Ready, "unexpected blockers: %+v", plan.Blockers)
	require.NotEmpty(t, plan.PlanDigest)

	// Wrong digest is rejected.
	_, err = nodes[0].ExecuteOperation(ctx, ExecRequest{
		Action:     ActionDrainForUpgrade,
		NodeID:     "1",
		PlanID:     plan.PlanID,
		PlanDigest: "deadbeef",
	})
	require.ErrorIs(t, err, ErrPlanDigestMismatch)

	// Execute drain for node 1: must evacuate leadership off all groups including catalog.
	res, err := nodes[0].ExecuteOperation(ctx, ExecRequest{
		Action:     ActionDrainForUpgrade,
		NodeID:     "1",
		PlanID:     plan.PlanID,
		PlanDigest: plan.PlanDigest,
	})
	require.NoError(t, err)
	require.Equal(t, "completed", res.Status)
	require.True(t, res.SafeToRestart, "remaining led groups: %v", res.RemainingLedGroups)
	require.Empty(t, res.RemainingLedGroups)
	require.Equal(t, DrainStateDrained, nodes[0].DrainState())

	// Observe reports node 1 as drained.
	obs, err := nodes[0].Observe(ctx)
	require.NoError(t, err)
	for _, nd := range obs.Nodes {
		if nd.ID == "1" {
			require.Equal(t, "drained", nd.State)
		}
	}

	// Plan + execute undrain for node 1.
	undrainPlan, err := nodes[0].PlanOperation(ctx, PlanRequest{Action: ActionUndrain, NodeID: "1"})
	require.NoError(t, err)
	require.True(t, undrainPlan.Ready, "unexpected blockers: %+v", undrainPlan.Blockers)

	undrainRes, err := nodes[0].ExecuteOperation(ctx, ExecRequest{
		Action:     ActionUndrain,
		NodeID:     "1",
		PlanID:     undrainPlan.PlanID,
		PlanDigest: undrainPlan.PlanDigest,
	})
	require.NoError(t, err)
	require.Equal(t, "completed", undrainRes.Status)
	require.Equal(t, DrainStateActive, nodes[0].DrainState())

	// Plan + execute balance_leaders.
	balPlan, err := nodes[0].PlanOperation(ctx, PlanRequest{Action: ActionBalanceLeaders})
	require.NoError(t, err)
	require.True(t, balPlan.Ready, "unexpected blockers: %+v", balPlan.Blockers)
	balRes, err := nodes[0].ExecuteOperation(ctx, ExecRequest{
		Action:     ActionBalanceLeaders,
		PlanID:     balPlan.PlanID,
		PlanDigest: balPlan.PlanDigest,
	})
	require.NoError(t, err)
	require.Equal(t, "completed", balRes.Status)
}

// awaitPlacementsReported waits until nodes[0]'s catalog holds, for every
// group, the configuration index its leader has.
func awaitPlacementsReported(t *testing.T, nodes []*Node) {
	t.Helper()
	require.Eventually(t, func() bool {
		v := nodes[0].view()
		for _, p := range append([]placement{v.Catalog}, v.Placements...) {
			reported := false
			for _, n := range nodes {
				g := n.group(p.Group)
				if g == nil {
					continue
				}
				if st := g.Status(); st.Leader == n.cfg.Peer.ID && st.ConfigIndex == p.Index {
					reported = true
				}
			}
			if !reported {
				return false
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond, "every leader's configuration is in the catalog")
}
