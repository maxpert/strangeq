//go:build darwin || linux

package clusterraft

import (
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

const (
	punchRaceGroup  = 51
	punchRaceChurn  = 52
	punchRaceBodies = 53
	punchRaceExtent = 256 << 10
	punchRaceLimit  = 10 << 20
)

// punchRace runs one journal under every actor that touches retained bytes:
// proposers and ackers (leases), readers (leases plus issued reads), pinners
// (registered pins whose leases are dropped at once), captures, checkpoints
// that replace ref pins, a second group whose checkpoints drive reclaim, and the
// punch worker. A span a reader or pinner holds must always pass its CRC.
type punchRace struct {
	t       *testing.T
	node    *journalGroupNode
	store   *journalSegmentStorage
	group   *Group
	churn   *Group
	machine *refTestMachine

	stop     atomic.Bool
	wg       sync.WaitGroup
	failMu   sync.Mutex
	failures []error

	published, acked, reads, pinned, captures, snapshots, samples, bodies, lost, pinnedBodies atomic.Int64
	busy                                                                                      atomic.Int64
}

func (r *punchRace) fail(format string, args ...any) {
	r.failMu.Lock()
	r.failures = append(r.failures, fmt.Errorf(format, args...))
	r.failMu.Unlock()
	r.stop.Store(true)
}

func (r *punchRace) loop(name string, step func(rng *rand.Rand) error) {
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		rng := rand.New(rand.NewPCG(uint64(len(name)), uint64(time.Now().UnixNano())))
		for !r.stop.Load() {
			if err := step(rng); err != nil {
				r.fail("%s: %v", name, err)
				return
			}
		}
	}()
}

// tolerable reports errors that mean the journal refused work, not that it broke.
func tolerable(err error) bool {
	return errors.Is(err, errJournalBusy) || errors.Is(err, errJournalTooLarge) || errors.Is(err, ErrBusy)
}

// lease retains a random live body under the machine lock, so the machine's own
// lease keeps the span alive until this one is taken.
func (r *punchRace) lease(rng *rand.Rand) (*journalRetainedSource, clusterproposal.BodyRef, bool, error) {
	m := r.machine
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.order) == 0 {
		return nil, clusterproposal.BodyRef{}, false, nil
	}
	ref := m.msgs[m.order[rng.IntN(len(m.order))]].ref
	lease, err := r.store.retainSource(journalRetirementRange{group: punchRaceGroup, start: ref.SpanStart, end: ref.SpanEnd}, nil, false)
	if err != nil {
		return nil, ref, false, fmt.Errorf("a live body could not be leased: %w", err)
	}
	return lease, ref, true, nil
}

func (r *punchRace) checkBody(what string, ref clusterproposal.BodyRef) error {
	raw := make([]byte, ref.Size)
	if err := readJournalAt(r.node.reader, raw, ref.SpanStart+int64(ref.Offset)); err != nil {
		return fmt.Errorf("%s %+v: %w", what, ref, err)
	}
	if got := crc32.Checksum(raw, journalChecksum); got != ref.CRC {
		return fmt.Errorf("%s span [%d,%d) body at +%d: CRC %08x, want %08x (first bytes %x)", what, ref.SpanStart, ref.SpanEnd, ref.Offset, got, ref.CRC, raw[:8])
	}
	return nil
}

func newPunchRace(t *testing.T) *punchRace {
	t.Helper()
	setPunchVars(t, 32<<10, 32<<10)
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, punchRaceExtent, punchRaceLimit, nil, journalSegmentHooks{})
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = node.close() })
	r := &punchRace{t: t, node: node, store: node.pinStore(), machine: newRefTestMachine()}
	r.machine.rawState = true
	r.group = openRefGroup(t, node, refGroupConfig(node, punchRaceGroup, r.machine))
	r.churn = openPinGroup(t, node, punchRaceChurn, false)
	return r
}

func (r *punchRace) start() {
	t := r.t
	// Proposers: 8 to 48 KiB bodies, each leased by the machine as it applies.
	for i := range 6 {
		r.loop(fmt.Sprintf("proposer%d", i), func(rng *rand.Rand) error {
			r.machine.mu.Lock()
			backlog := len(r.machine.order)
			r.machine.mu.Unlock()
			if backlog > 100 {
				time.Sleep(time.Millisecond)
				return nil
			}
			ctx := t.Context()
			body := refTestBody(8<<10+rng.IntN(40<<10), byte(1+rng.IntN(255)))
			_, err := r.group.Propose(ctx, body)
			switch {
			case err == nil:
				r.published.Add(1)
			case tolerable(err):
				r.busy.Add(1)
				time.Sleep(time.Millisecond)
			default:
				return err
			}
			return nil
		})
	}
	// The acker settles the oldest body or one of the 30 oldest once 60 are
	// live, so held and dead bodies interleave in every extent and old extents drain.
	r.loop("acker", func(rng *rand.Rand) error {
		r.machine.mu.Lock()
		var id uint64
		if n := len(r.machine.order); n > 60 {
			id = r.machine.order[0]
			if rng.IntN(2) == 0 {
				id = r.machine.order[rng.IntN(30)]
			}
		}
		r.machine.mu.Unlock()
		if id == 0 {
			time.Sleep(200 * time.Microsecond)
			return nil
		}
		_, err := r.group.Propose(t.Context(), refTestAck(id))
		switch {
		case err == nil:
			r.acked.Add(1)
		case tolerable(err):
			r.busy.Add(1)
		default:
			return err
		}
		return nil
	})
	// Readers hold a lease and an issued read range, then read the body.
	for i := range 2 {
		r.loop(fmt.Sprintf("reader%d", i), func(rng *rand.Rand) error {
			lease, ref, ok, err := r.lease(rng)
			if err != nil || !ok {
				return err
			}
			defer lease.release()
			unpin, err := r.store.pinReadRange(ref.SpanStart, ref.SpanEnd)
			if err != nil {
				return fmt.Errorf("a leased span could not be read-pinned: %w", err)
			}
			defer unpin()
			r.reads.Add(1)
			return r.checkBody("leased read", ref)
		})
	}
	// Body records belong to no Raft entry, so nothing but the lease keeps them
	// once the extent is sealed and covered. Hold each across rotations.
	for i := range 2 {
		r.loop(fmt.Sprintf("bodylease%d", i), func(rng *rand.Rand) error {
			body := make([]byte, 8<<10+rng.IntN(16<<10))
			fill := byte(1 + rng.IntN(255))
			for j := range body {
				body[j] = fill + byte(j)
			}
			span, err := r.node.appendBodyRecord(punchRaceBodies, body)
			if err != nil {
				if tolerable(err) {
					time.Sleep(time.Millisecond)
					return nil
				}
				return err
			}
			lease, err := r.store.retainSource(span, nil, false)
			if err != nil {
				r.lost.Add(1) // the extent was reclaimed or fenced before the lease landed
				return nil
			}
			defer lease.release()
			ref := clusterproposal.BodyRef{SpanStart: span.start, SpanEnd: span.end, Size: uint32(len(body)), CRC: crc32.Checksum(body, journalChecksum)}
			for range 1 + rng.IntN(40) {
				time.Sleep(time.Duration(rng.IntN(10000)) * time.Microsecond)
				if err := r.checkBody("body record lease", ref); err != nil {
					return err
				}
			}
			r.bodies.Add(1)
			if rng.IntN(2) == 0 {
				return nil
			}
			// A receiver pins what it staged, then drops the lease.
			owner := journalPinOwner{group: punchRaceBodies, name: fmt.Sprintf("%s%d-%d", journalPinTransferPrefix, i, rng.Uint64())}
			if err := r.store.registerPins(owner, journalPinSet{spans: []journalRetirementRange{span}}); err != nil {
				return fmt.Errorf("a leased body record could not be pinned: %w", err)
			}
			lease.release()
			defer r.store.releasePins(owner)
			for range 1 + rng.IntN(40) {
				time.Sleep(time.Duration(rng.IntN(10000)) * time.Microsecond)
				if err := r.checkBody("body record pin", ref); err != nil {
					return err
				}
			}
			r.pinnedBodies.Add(1)
			return nil
		})
	}
	// Pinners register the span, drop the lease, and keep checking the body
	// while only the pin holds it.
	for i := range 2 {
		r.loop(fmt.Sprintf("pinner%d", i), func(rng *rand.Rand) error {
			lease, ref, ok, err := r.lease(rng)
			if err != nil || !ok {
				return err
			}
			owner := journalPinOwner{group: punchRaceGroup, name: fmt.Sprintf("race-pin-%d-%d", i, rng.Uint64())}
			span := journalRetirementRange{group: punchRaceGroup, start: ref.SpanStart, end: ref.SpanEnd}
			err = r.store.registerPins(owner, journalPinSet{spans: []journalRetirementRange{span}})
			lease.release()
			if err != nil {
				return fmt.Errorf("a leased span could not be pinned: %w", err)
			}
			defer r.store.releasePins(owner)
			for range 1 + rng.IntN(4) {
				time.Sleep(time.Duration(rng.IntN(800)) * time.Microsecond)
				if err := r.checkBody("pinned read", ref); err != nil {
					return err
				}
			}
			r.pinned.Add(1)
			return nil
		})
	}
	// Captures defer lease releases of their group for as long as they live.
	r.loop("capture", func(rng *rand.Rand) error {
		unpin, err := r.group.pinJournalCapture()
		if err != nil {
			return err
		}
		time.Sleep(time.Duration(rng.IntN(3000)) * time.Microsecond)
		unpin()
		r.captures.Add(1)
		return nil
	})
	// Ref checkpoints pin every live body and release the previous pins.
	r.loop("snapshot", func(rng *rand.Rand) error {
		time.Sleep(time.Duration(5+rng.IntN(20)) * time.Millisecond)
		if err := r.group.Snapshot(t.Context()); err != nil && !tolerable(err) {
			return err
		}
		r.snapshots.Add(1)
		return nil
	})
	// The quota never charges less than the extents and checkpoint it holds:
	// releases follow the charge reduction, and reservations only add.
	r.loop("quota", func(rng *rand.Rand) error {
		time.Sleep(time.Duration(1+rng.IntN(3)) * time.Millisecond)
		r.store.mu.RLock()
		var charged int64
		for i, extent := range r.store.manifest.extents {
			if i == len(r.store.manifest.extents)-1 {
				charged += r.store.end - extent.base
			} else {
				charged += r.store.extentChargeLocked(extent.id)
			}
		}
		if r.store.manifest.checkpoint.valid() {
			charged += r.store.manifest.checkpoint.size
		}
		r.store.quota.mu.Lock()
		used := r.store.quota.used
		r.store.quota.mu.Unlock()
		r.store.mu.RUnlock()
		if used < charged {
			return fmt.Errorf("quota used %d is below the %d bytes its extents and checkpoint charge", used, charged)
		}
		r.samples.Add(1)
		return nil
	})
	// A second group's entries die with its checkpoints, which moves the node
	// checkpoint forward and lets reclaim and the punch worker see the extents.
	r.loop("churn", func(rng *rand.Rand) error {
		if _, err := r.churn.Propose(t.Context(), make([]byte, 4<<10+rng.IntN(20<<10))); err != nil && !tolerable(err) {
			return err
		}
		if err := r.churn.Snapshot(t.Context()); err != nil && !tolerable(err) {
			return err
		}
		return nil
	})
}

func (r *punchRace) finish() {
	r.stop.Store(true)
	r.wg.Wait()
	r.failMu.Lock()
	defer r.failMu.Unlock()
	for _, err := range r.failures {
		r.t.Error(err)
	}
	require.Empty(r.t, r.failures)
}

// settle brings the journal to rest after the actors stop: no admitted work,
// no punch pass, no pressure episode, and no writer wake or index build in
// flight. Then the quota must charge exactly what the extents and the
// selected checkpoint hold. Every assertion runs with no lock held: a failure
// runs the cleanups, and closing a group takes the store lock.
func settleJournal(t *testing.T, node *journalGroupNode) {
	t.Helper()
	store := node.pinStore()
	require.Eventually(t, func() bool {
		store.quota.mu.Lock()
		defer store.quota.mu.Unlock()
		return store.quota.bounded == 0
	}, 5*time.Second, 5*time.Millisecond, "admitted work never finished")
	// A punch pass releases its bytes after it leaves the store lock, as a
	// reclaim does once its delete is durable; stopping the worker waits for
	// its pass to finish. The test then runs a full pass itself.
	store.stopPunchWorker()
	store.quota.mu.Lock()
	store.quota.limit = store.quota.used * 2 // the worker idles below a quarter of the quota
	store.quota.mu.Unlock()
	store.punchFull.Store(true)
	store.punchPass()
	store.mu.RLock()
	fenced := len(store.punching)
	store.mu.RUnlock()
	require.False(t, store.punchFull.Load(), "the pass covered every extent")
	require.Zero(t, fenced, "a finished pass leaves no range fenced")
	// Inside a pressure episode the group tick keeps kicking the writer. With
	// the quota far from every line the episode ends and nothing kicks it.
	store.quota.mu.Lock()
	store.quota.limit = 1 << 40
	store.quota.mu.Unlock()
	require.Eventually(t, func() bool {
		return !store.quota.maintenanceDue(time.Now())
	}, 10*time.Second, 5*time.Millisecond, "the pressure episode never ended")
	// A strict writer installs an index build that finished after its last
	// append only when it wakes again, so wake it, as the group tick's
	// pressure kick wakes an idle writer, until it waits with no wake, no
	// request and no build pending. Then nothing else can move the quota.
	w := node.writer
	out := w.file.(*journalSegmentOutput)
	require.Eventually(t, func() bool {
		w.mu.Lock()
		idle := w.parked && !w.maintenanceReady && len(w.queue) == 0 && out.checkpointBuild == nil
		w.mu.Unlock()
		if !idle {
			out.checkpointReady()
		}
		return idle
	}, 10*time.Second, 5*time.Millisecond, "the writer never came to rest")
	used, charged := quotaAndCharges(store)
	require.Equal(t, used, charged, "used never settled to the extent charges plus checkpoint files")
}

func TestPunchRaceKeepsEveryHeldSpanReadable(t *testing.T) {
	r := newPunchRace(t)
	start := time.Now()
	r.start()
	// Five seconds of races, and on a slow machine until reclaim and the
	// punch worker have both acted, so the assertions below are never vacuous.
	acted := func() bool {
		return manifestExtents(r.store)[0].base > 0 && r.store.retentionStats(&r.store.punch).PunchedBytes > 0
	}
	for !r.stop.Load() && (time.Since(start) < 5*time.Second || (!acted() && time.Since(start) < 30*time.Second)) {
		time.Sleep(20 * time.Millisecond)
	}
	r.finish()
	settleJournal(t, r.node)

	stats := r.store.retentionStats(&r.store.punch)
	t.Logf("published %d acked %d busy %d reads %d pinned %d bodies %d (pinned %d) lost %d captures %d snapshots %d; punch passes %d bytes %d syncs %d; extents %d used %d/%d",
		r.published.Load(), r.acked.Load(), r.busy.Load(), r.reads.Load(), r.pinned.Load(), r.bodies.Load(), r.pinnedBodies.Load(), r.lost.Load(), r.captures.Load(), r.snapshots.Load(),
		stats.PunchPasses, stats.PunchedBytes, stats.PunchSyncs, stats.Extents, stats.Used, stats.Limit)
	require.NotZero(t, r.published.Load())
	require.NotZero(t, r.acked.Load())
	require.NotZero(t, r.reads.Load())
	require.NotZero(t, r.pinned.Load())
	require.NotZero(t, r.captures.Load())
	require.NotZero(t, r.samples.Load())
	require.NotZero(t, r.bodies.Load())
	require.NotZero(t, r.pinnedBodies.Load())
	require.Less(t, r.lost.Load()*10, r.bodies.Load()+10, "most body records must be leased before anything can take them")
	require.NotZero(t, stats.PunchedBytes, "the worker never punched, so the race proved nothing")
	require.NotZero(t, manifestExtents(r.store)[0].base, "reclaim never dropped an extent")
	require.Zero(t, stats.PunchFailures)

	r.store.mu.RLock()
	recoveryErr, fenced := r.store.recoveryErr, len(r.store.punching)
	r.store.mu.RUnlock()
	require.NoError(t, recoveryErr)
	require.Zero(t, fenced)
	r.machine.bodiesReadable(t, r.node)

	// The journal reopens with the same live set and the quota charges what is allocated.
	want := orderedRefs(r.machine)
	require.NoError(t, r.group.Snapshot(t.Context()))
	require.NoError(t, r.group.Close())
	require.NoError(t, r.churn.Close())
	require.NoError(t, r.node.close())
	node := openSegmentedGroupNodeForRace(t, r.node.dir)
	restored := newRefTestMachine()
	restored.rawState = true
	group := openTestJournalGroup(t, node, refGroupConfig(node, punchRaceGroup, restored))
	require.Equal(t, want, orderedRefs(restored), "the restored backlog differs")
	restored.bodiesReadable(t, node)
	// The reopened store's worker runs the full pass that loading the pins asks for.
	settleJournal(t, node)
	require.NoError(t, group.Close())
}

// orderedRefs is the machine's live bodies in delivery order. Restoring a raw
// ref checkpoint renumbers the ids, so the refs are what must match.
func orderedRefs(m *refTestMachine) []clusterproposal.BodyRef {
	m.mu.Lock()
	defer m.mu.Unlock()
	refs := make([]clusterproposal.BodyRef, len(m.order))
	for i, id := range m.order {
		refs[i] = m.msgs[id].ref
	}
	return refs
}

func openSegmentedGroupNodeForRace(t *testing.T, dir string) *journalGroupNode {
	t.Helper()
	node, err := openSegmentedGroupNode(dir, false, false, punchRaceExtent, punchRaceLimit, nil, journalSegmentHooks{})
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = node.close() })
	return node
}
