package clusterraft

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	livenessExtentBytes = 16 << 20
	livenessQuotaBytes  = 256 << 20
	livenessFillBytes   = 4 << 20
	livenessMaxFills    = 400
	livenessGrowthLimit = 1 << 20
)

// livenessMachine keeps no state, so a 4 MiB command costs journal bytes only.
type livenessMachine struct{}

func (livenessMachine) Apply([]byte) []byte       { return nil }
func (livenessMachine) Snapshot() ([]byte, error) { return []byte("s"), nil }
func (livenessMachine) Restore([]byte) error      { return nil }

type livenessEnv struct {
	t       *testing.T
	node    *journalGroupNode
	store   *journalSegmentStorage
	process bool
}

func newLivenessEnv(t *testing.T, process bool) *livenessEnv {
	t.Helper()
	return newLivenessEnvAt(t, process, livenessExtentBytes, livenessQuotaBytes)
}

// newLivenessEnvAt is newLivenessEnv with the extent size and quota chosen.
// Every append and tick under pressure runs the maintenance pass and the seal
// dry run, so recovery is bounded by steps, not by wall time.
func newLivenessEnvAt(t *testing.T, process bool, extentBytes, quotaBytes int64) *livenessEnv {
	t.Helper()
	setPressureVars(t, 0, 0, forcedSealExtentLimit)
	hooks := journalSegmentHooks{}
	if process {
		hooks = journalSegmentHooks{processRoots: true, processBootID: "kernel-A"}
	}
	// The fills hold checkpoints; a hold that expired before the journal
	// reached pressure would let checkpoints reclaim what the fill writes.
	saved := checkpointHoldTTL
	checkpointHoldTTL = time.Hour
	t.Cleanup(func() { checkpointHoldTTL = saved })
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, extentBytes, quotaBytes, nil, hooks)
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = node.close() })
	return &livenessEnv{t: t, node: node, store: node.pinStore(), process: process}
}

func (e *livenessEnv) config(id uint64, machine Machine, background bool) Config {
	return Config{
		ID: 1, GroupID: id, Dir: filepath.Join(e.node.dir, fmt.Sprintf("group-%d", id)), Peers: []uint64{1},
		Machine: machine, TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
		ProcessDurability: e.process, DeferJournalCommit: e.process, BackgroundJournalCheckpoints: background,
	}
}

func (e *livenessEnv) open(id uint64, machine Machine, background bool) *Group {
	e.t.Helper()
	return openRefGroup(e.t, e.node, e.config(id, machine, background))
}

func (e *livenessEnv) used() int64 { return e.store.quota.usedBytes() }

// diagnostics names what holds the extents.
func (e *livenessEnv) diagnostics() string {
	e.store.mu.RLock()
	defer e.store.mu.RUnlock()
	var extents []string
	for _, extent := range e.store.manifest.extents {
		extents = append(extents, fmt.Sprintf("[id %d base %d sealed %d]", extent.id, extent.base, extent.sealedBytes))
	}
	owners := make(map[uint64]bool, len(e.store.checkpointOwners))
	for id, spans := range e.store.checkpointOwners {
		owners[id] = len(spans) != 0
	}
	pins := make([]string, 0, len(e.store.pins))
	for owner, set := range e.store.pins {
		pins = append(pins, fmt.Sprintf("%d/%s:%v", owner.group, owner.name, set.spans))
	}
	return fmt.Sprintf("used %d of %d, underPressure %v, extents %v, checkpoint owners %v, pins %v",
		e.store.quota.usedBytes(), e.store.quota.limit, e.store.quota.underPressure(), extents, owners, pins)
}

func (e *livenessEnv) extentCount() int {
	e.store.mu.RLock()
	defer e.store.mu.RUnlock()
	return len(e.store.manifest.extents)
}

func (e *livenessEnv) activeExtent() journalSegmentExtent {
	e.store.mu.RLock()
	defer e.store.mu.RUnlock()
	return e.store.manifest.extents[len(e.store.manifest.extents)-1]
}

// checkpointOwns reports whether the installed checkpoint retains entries in the extent.
func (e *livenessEnv) checkpointOwns(id uint64) bool {
	e.store.mu.RLock()
	defer e.store.mu.RUnlock()
	return len(e.store.checkpointOwners[id]) != 0
}

func (e *livenessEnv) firstExtentBase() int64 {
	e.store.mu.RLock()
	defer e.store.mu.RUnlock()
	return e.store.manifest.extents[0].base
}

// fillToPressure runs fill until the quota is under pressure. It never
// proposes past that point.
func (e *livenessEnv) fillToPressure(fill func()) {
	e.t.Helper()
	for range livenessMaxFills {
		if e.store.quota.underPressure() {
			return
		}
		fill()
	}
	require.True(e.t, e.store.quota.underPressure(), "no pressure after %d fills: %s", livenessMaxFills, e.diagnostics())
}

// fillToAlarm runs fill until usage reaches the alarm set line, which sits
// below the pressure point.
func (e *livenessEnv) fillToAlarm(fill func()) {
	e.t.Helper()
	set, _ := journalAlarmThresholds(e.store.quota.limit, e.store.quota.streams)
	for range livenessMaxFills {
		if e.used() >= set {
			break
		}
		fill()
	}
	require.GreaterOrEqual(e.t, e.used(), set, "alarm line not reached: %s", e.diagnostics())
	require.False(e.t, e.store.quota.underPressure(), "fill overshot the alarm band: %s", e.diagnostics())
}

// driveUntil runs step every 50 ms until done, and proves the journal made
// room without growing by more than 1 MiB of append volume.
func (e *livenessEnv) driveUntil(timeout time.Duration, step func(), done func() bool) {
	e.t.Helper()
	start := e.used()
	peak := start
	deadline := time.Now().Add(timeout)
	for {
		step()
		peak = max(peak, e.used())
		if done() {
			break
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("liveness: journal still held after %s of draining: %s, retention: %s",
				timeout, e.diagnostics(), e.store.retentionSummary())
		}
		time.Sleep(50 * time.Millisecond)
	}
	require.Less(e.t, peak-start, int64(livenessGrowthLimit), "recovery needed append volume: %s", e.diagnostics())
}

func livenessPropose(t *testing.T, g *Group, command []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err := g.Propose(ctx, command)
	require.NoError(t, err)
}

func livenessTick(t *testing.T, g *Group) {
	t.Helper()
	require.NoError(t, g.Tick(t.Context()))
}

func livenessModes(t *testing.T, run func(t *testing.T, process bool)) {
	t.Run("strict", func(t *testing.T) { run(t, false) })
	t.Run("process-roots", func(t *testing.T) { run(t, true) })
}

func TestLivenessStaleSegmentOwners(t *testing.T) {
	livenessModes(t, func(t *testing.T, process bool) {
		env := newLivenessEnv(t, process)
		group := env.open(11, livenessMachine{}, false)
		body := bytes.Repeat([]byte{'x'}, livenessFillBytes)
		release := group.holdCheckpoints(0)
		env.fillToPressure(func() { livenessPropose(t, group, body) })
		require.NoError(t, waitTestLocalWrites(t.Context(), group))
		release()
		require.NoError(t, group.Snapshot(t.Context()))

		small := bytes.Repeat([]byte{'s'}, 64)
		env.driveUntil(15*time.Second, func() { livenessPropose(t, group, small) }, func() bool {
			return !env.store.quota.underPressure() && env.extentCount() <= 2
		})
	})
}

func TestLivenessCatalogEntriesPinExtent(t *testing.T) {
	env := newLivenessEnv(t, false)
	catalog := env.open(10, &testMachine{}, false)
	for range 4 {
		livenessPropose(t, catalog, bytes.Repeat([]byte{'c'}, 64))
	}
	data := env.open(11, livenessMachine{}, false)
	body := bytes.Repeat([]byte{'x'}, livenessFillBytes)
	release := data.holdCheckpoints(0)
	env.fillToPressure(func() { livenessPropose(t, data, body) })
	require.NoError(t, waitTestLocalWrites(t.Context(), data))
	release()
	require.NoError(t, data.Snapshot(t.Context()))

	catalogEntries := func() int {
		catalog.mu.Lock()
		defer catalog.mu.Unlock()
		return len(catalog.store.state.entries)
	}
	small := bytes.Repeat([]byte{'s'}, 64)
	env.driveUntil(15*time.Second, func() {
		livenessTick(t, catalog)
		livenessTick(t, data)
		livenessPropose(t, data, small)
	}, func() bool {
		return !env.store.quota.underPressure() && env.firstExtentBase() > 0 && catalogEntries() == 0
	})
}

// livenessStuckSetup publishes one small stuck message, fills the journal with
// 4 MiB bodies, snapshots (pinning every span), then acks every filler.
func livenessStuckSetup(t *testing.T, process bool) (*livenessEnv, *Group, *refTestMachine, uint64) {
	return livenessStuckSetupTo(t, process, (*livenessEnv).fillToPressure)
}

// livenessStuckSetupTo is livenessStuckSetup with the fill target chosen.
func livenessStuckSetupTo(t *testing.T, process bool, fillTo func(*livenessEnv, func())) (*livenessEnv, *Group, *refTestMachine, uint64) {
	return livenessStuckSetupIn(t, newLivenessEnv(t, process), fillTo)
}

// livenessStuckSetupIn is livenessStuckSetupTo on an env of the caller's.
func livenessStuckSetupIn(t *testing.T, env *livenessEnv, fillTo func(*livenessEnv, func())) (*livenessEnv, *Group, *refTestMachine, uint64) {
	machine := newRefTestMachine()
	const groupID = 21
	group := env.open(groupID, machine, true)
	require.Equal(t, uint64(1), proposeRef(t, group, refTestBody(1024, 'S')))
	var fillers []uint64
	fillTo(env, func() {
		fillers = append(fillers, proposeRef(t, group, refTestBody(livenessFillBytes-1, 'P')))
	})
	require.NoError(t, waitTestLocalWrites(t.Context(), group))
	require.NoError(t, group.Snapshot(t.Context()))
	for _, id := range fillers {
		proposeRef(t, group, refTestAck(id))
	}
	require.NoError(t, waitTestLocalWrites(t.Context(), group))
	return env, group, machine, groupID
}

// livenessPinsOnlyStuck reports whether the only pin owner is a blob of the
// group whose spans lie inside the stuck message's span.
func livenessPinsOnlyStuck(env *livenessEnv, machine *refTestMachine, groupID uint64) bool {
	machine.mu.Lock()
	stuck := machine.msgs[1]
	machine.mu.Unlock()
	if stuck == nil {
		return false
	}
	env.store.mu.RLock()
	defer env.store.mu.RUnlock()
	if len(env.store.pins) != 1 {
		return false
	}
	for owner, set := range env.store.pins {
		if owner.group != groupID {
			return false
		}
		for _, span := range set.spans {
			if span.start < stuck.ref.SpanStart || span.end > stuck.ref.SpanEnd {
				return false
			}
		}
	}
	return true
}

func TestLivenessStaleSnapshotPins(t *testing.T) {
	livenessModes(t, func(t *testing.T, process bool) {
		env, group, machine, groupID := livenessStuckSetup(t, process)
		env.driveUntil(15*time.Second, func() {
			livenessTick(t, group)
			proposeRef(t, group, refTestAck(0))
		}, func() bool {
			return !env.store.quota.underPressure() && livenessPinsOnlyStuck(env, machine, groupID)
		})
		machine.bodiesReadable(t, env.node)
	})
}

func TestLivenessWithoutAppends(t *testing.T) {
	env, group, machine, groupID := livenessStuckSetup(t, false)
	env.driveUntil(15*time.Second, func() { livenessTick(t, group) }, func() bool {
		return !env.store.quota.underPressure() && livenessPinsOnlyStuck(env, machine, groupID)
	})
	machine.bodiesReadable(t, env.node)
}

// A quota of four extents, smaller than the reserve floor assumes: the
// pressure line sits under two extents and the alarm clear line under one.
// One stuck message pins a span of the first extent; every other message is
// acked. A small configured quota must not wedge the node: it leaves
// pressure and the alarm band as a quota of many extents does. The first
// extent is freed by a
// forced seal, whose fresh index drops the checkpoint entries that kept
// the punch from it.
//
// Then live bodies fill an extent the installed checkpoint owns, and a
// snapshot compacts those entries. A seal would free only the entries'
// bytes, so pressure passes over that extent make no forced seal.
func TestLivenessSmallQuotaLeavesPressure(t *testing.T) {
	livenessModes(t, func(t *testing.T, process bool) {
		env := newLivenessEnvAt(t, process, 64<<20, livenessQuotaBytes)
		env, group, machine, groupID := livenessStuckSetupIn(t, env, (*livenessEnv).fillToPressure)
		out := env.node.writer.file.(*journalSegmentOutput)
		_, clearLine := journalAlarmThresholds(env.store.quota.limit, env.store.quota.streams)
		env.driveUntil(15*time.Second, func() {
			livenessTick(t, group)
			proposeRef(t, group, refTestAck(0))
		}, func() bool {
			return env.used() < clearLine && livenessPinsOnlyStuck(env, machine, groupID)
		})
		machine.bodiesReadable(t, env.node)
		seals := out.forcedSeals.Load()
		require.NotZero(t, seals, "the wedge clears through a forced seal")

		live := env.activeExtent()
		env.fillToPressure(func() { proposeRef(t, group, refTestBody(livenessFillBytes-1, 'L')) })
		require.NoError(t, waitTestLocalWrites(t.Context(), group))
		require.Eventually(t, func() bool {
			out.checkpointReady()
			return env.checkpointOwns(live.id)
		}, 10*time.Second, 10*time.Millisecond, "the rotation's checkpoint must own the live extent: %s", env.diagnostics())
		require.NoError(t, group.Snapshot(t.Context()))
		group.mu.Lock()
		retained := len(group.store.state.entries)
		group.mu.Unlock()
		require.Zero(t, retained, "the snapshot compacts every entry")
		require.True(t, env.store.quota.underPressure(), env.diagnostics())

		waitPasses(t, out, 5)
		require.Equal(t, seals, out.forcedSeals.Load(), "a seal would free only compacted entries: %s", env.diagnostics())
		require.True(t, env.checkpointOwns(live.id), "the passes saw the stale owner: %s", env.diagnostics())
		machine.bodiesReadable(t, env.node)
	})
}

// Usage that sits inside the alarm band never reaches the pressure point, yet
// the alarm stays raised until the stale snapshot pins are gone.
func TestLivenessAlarmBandWithoutPressure(t *testing.T) {
	env, group, machine, groupID := livenessStuckSetupTo(t, false, (*livenessEnv).fillToAlarm)
	_, clear := journalAlarmThresholds(env.store.quota.limit, env.store.quota.streams)
	require.False(t, env.store.quota.underPressure(), env.diagnostics())
	env.driveUntil(15*time.Second, func() { livenessTick(t, group) }, func() bool {
		return env.used() < clear && livenessPinsOnlyStuck(env, machine, groupID)
	})
	machine.bodiesReadable(t, env.node)
}

// A pass that drops usage below the alarm clear line must still finish the
// seal, install and certify it started.
func TestLivenessMaintenanceOutlivesAlarmBand(t *testing.T) {
	env := newLivenessEnv(t, true)
	group := env.open(11, livenessMachine{}, false)
	_, clear := journalAlarmThresholds(env.store.quota.limit, env.store.quota.streams)
	body := bytes.Repeat([]byte{'x'}, livenessFillBytes)
	// Maintenance starts at the clear line, so without the hold a slow fill
	// is reclaimed on the way up and never settles inside the alarm band.
	release := group.holdCheckpoints(0)
	env.fillToAlarm(func() { livenessPropose(t, group, body) })
	require.NoError(t, waitTestLocalWrites(t.Context(), group))
	release()
	require.NoError(t, group.Snapshot(t.Context()))

	small := bytes.Repeat([]byte{'s'}, 64)
	env.driveUntil(15*time.Second, func() { livenessPropose(t, group, small) }, func() bool {
		return env.used() < clear && env.extentCount() <= 2
	})
}

func TestStrictAbortedStreamDoesNotBlockMaintenance(t *testing.T) {
	saved := snapshotStagingIdleTTL
	snapshotStagingIdleTTL = 100 * time.Millisecond
	t.Cleanup(func() { snapshotStagingIdleTTL = saved })

	e := newQuotaXferEnv(t, 8<<20, 128<<20)
	stream := quotaXferStream(160, 256<<10)
	for offset := 0; offset < len(stream)*3/4; offset += 1 << 20 {
		_, err := e.chunk(stream, offset, 1<<20)
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return len(xferPinOwners(e.node, journalPinTransferPrefix)) == 0 },
		5*time.Second, 10*time.Millisecond, "the idle staging must expire and release its pins")
	q := e.node.pinStore().quota
	before := q.usedBytes()
	require.Greater(t, before, int64(16<<20))

	deadline := time.Now().Add(3 * time.Second)
	for q.usedBytes() >= before && time.Now().Before(deadline) {
		require.NoError(t, e.follower.Tick(t.Context()))
		time.Sleep(20 * time.Millisecond)
	}
	out := e.node.writer.file.(*journalSegmentOutput)
	require.Less(t, q.usedBytes(), before, "maintenance never ran: pressure passes=%d", out.pressurePasses.Load())
}
