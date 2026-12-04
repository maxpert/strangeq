//go:build darwin || linux

package clusterraft

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

const (
	punchTestGroupA = uint64(1)
	punchTestGroupB = uint64(2)
	punchTestRecord = 100 << 10
	punchTestFill   = 0x5a
)

// setPunchVars makes the worker fast and sets the pass and sync thresholds.
// Call it before starting a worker; the values are restored when the test ends.
func setPunchVars(t *testing.T, deadBytes, syncBytes int64) {
	t.Helper()
	pass, busy, dead, sync := punchPassInterval, punchBusyInterval, punchMinDeadBytes, punchSyncBytes
	t.Cleanup(func() {
		punchPassInterval, punchBusyInterval, punchMinDeadBytes, punchSyncBytes = pass, busy, dead, sync
	})
	punchPassInterval, punchBusyInterval = 5*time.Millisecond, 5*time.Millisecond
	punchMinDeadBytes, punchSyncBytes = deadBytes, syncBytes
}

// punchFixture is a real journal whose sealed extents each hold four records of
// group A and four of group B, interleaved, with a checkpoint that covers all
// of them and a lease on every record.
type punchFixture struct {
	t           *testing.T
	output      *journalSegmentOutput
	reader      *journalSegmentReader
	store       *journalSegmentStorage
	extentBytes int64
	leases      map[uint64][]*testSpanHold
	spans       map[uint64][]journalRetirementRange
}

func newPunchFixture(t *testing.T, sealed int, limit int64, hooks journalSegmentHooks) *punchFixture {
	t.Helper()
	body := bytes.Repeat([]byte{punchTestFill}, punchTestRecord)
	var records []journalRecord
	for range 4 {
		records = append(records, journalRecord{group: punchTestGroupA, body: body}, journalRecord{group: punchTestGroupB, body: body})
	}
	first, _, err := encodeJournalFrame(nil, 1, records)
	require.NoError(t, err)
	extentBytes := int64(len(first))
	if limit == 0 {
		limit = int64(sealed+1) * extentBytes * 3
	}
	output, reader, _ := openTestRetainedJournalSegments(t, t.TempDir(), true, extentBytes, limit, hooks, nil)
	f := &punchFixture{
		t: t, output: output, reader: reader, store: reader.store, extentBytes: extentBytes,
		leases: map[uint64][]*testSpanHold{}, spans: map[uint64][]journalRetirementRange{},
	}
	for i := 0; i <= sealed; i++ {
		frame, locations, err := encodeJournalFrame(nil, uint64(i+1), records)
		require.NoError(t, err)
		base := int64(i) * extentBytes
		writeRetainedJournalFixtureFrame(t, output, frame, base)
		if i == sealed {
			break
		}
		for j, record := range records {
			span := journalRetirementRange{group: record.group, start: base + locations[j].offset, end: base + locations[j].offset + int64(locations[j].size)}
			lease, err := retainForTest(f.store, span)
			require.NoError(t, err)
			f.leases[record.group] = append(f.leases[record.group], lease)
			f.spans[record.group] = append(f.spans[record.group], span)
		}
	}
	t.Cleanup(func() {
		for _, leases := range f.leases {
			for _, lease := range leases {
				lease.release()
			}
		}
	})
	f.store.mu.Lock()
	extents := f.store.manifest.extents
	f.store.manifest.checkpoint = journalSegmentCheckpointRef{
		sequence: extents[sealed].firstSequence - 1, end: extents[sealed].base, name: "ck",
	}
	f.store.mu.Unlock()
	return f
}

func (f *punchFixture) release(group uint64) {
	for _, lease := range f.leases[group] {
		lease.release()
	}
	f.leases[group] = nil
}

func (f *punchFixture) spanBytes(group uint64) int64 {
	var n int64
	for _, span := range f.spans[group] {
		n += span.end - span.start
	}
	return n
}

func (f *punchFixture) used() int64 {
	f.store.quota.mu.Lock()
	defer f.store.quota.mu.Unlock()
	return f.store.quota.used
}

func (f *punchFixture) sealedCharges() map[uint64]int64 {
	f.store.mu.RLock()
	defer f.store.mu.RUnlock()
	charges := map[uint64]int64{}
	for _, extent := range f.store.manifest.extents[:len(f.store.manifest.extents)-1] {
		charges[extent.id] = f.store.extentChargeLocked(extent.id)
	}
	return charges
}

func (f *punchFixture) allocated() map[uint64]int64 {
	f.t.Helper()
	allocated := map[uint64]int64{}
	for id := range f.sealedCharges() {
		n, err := allocatedExtentBytes(f.store.path(id))
		require.NoError(f.t, err)
		allocated[id] = n
	}
	return allocated
}

func (f *punchFixture) failure() error {
	f.store.mu.RLock()
	defer f.store.mu.RUnlock()
	return f.store.recoveryErr
}

func (f *punchFixture) punchingRanges() int {
	f.store.mu.RLock()
	defer f.store.mu.RUnlock()
	return len(f.store.punching)
}

func (f *punchFixture) readSpan(span journalRetirementRange, offset int64, n int) []byte {
	f.t.Helper()
	data := make([]byte, n)
	_, err := f.reader.ReadAt(data, span.start+offset)
	require.NoError(f.t, err)
	return data
}

func TestPunchWorkerFreesDeadBytesOfInterleavedGroups(t *testing.T) {
	setPunchVars(t, 64<<10, 64<<10)
	// The worker idles below a quarter of the quota, so the quota is sized to
	// keep the punched journal above that line.
	f := newPunchFixture(t, 6, 12<<20, journalSegmentHooks{})
	before := f.used()
	f.store.startPunchWorker()
	f.release(punchTestGroupA)

	// Each of 6 extents keeps B's four records, the active extent its whole
	// frame, and at most 8 KiB of block slop per dead run it cannot punch.
	bound := f.spanBytes(punchTestGroupB) + f.extentBytes + 6*5*2*journalPunchAlign
	require.Eventually(t, func() bool { return f.used() <= bound }, time.Second, 2*time.Millisecond,
		"used %d never fell to %d from %d", f.used(), bound, before)
	// Later wakes can start another pass; stopping the worker waits for it.
	f.store.stopPunchWorker()
	requireQuotaMatchesCharges(t, f.store)
	require.Zero(t, f.punchingRanges(), "a finished pass leaves no range fenced")
	require.NoError(t, f.failure())

	stats := f.store.retentionStats(&f.store.punch)
	require.NotZero(t, stats.PunchPasses)
	require.GreaterOrEqual(t, stats.PunchedBytes, uint64(6*4*(punchTestRecord-2*journalPunchAlign)))
	require.NotZero(t, stats.PunchSyncs)
	require.Zero(t, stats.PunchFailures)

	for i, span := range f.spans[punchTestGroupB] {
		require.Equal(t, bytes.Repeat([]byte{punchTestFill}, punchTestRecord), f.readSpan(span, 0, punchTestRecord), "held body %d changed", i)
	}
	for _, span := range f.spans[punchTestGroupA] {
		require.Equal(t, make([]byte, journalPunchAlign), f.readSpan(span, 48<<10, journalPunchAlign), "a dead record must read as a hole")
	}
}

func TestPunchWorkerIdleBelowQuarterQuota(t *testing.T) {
	setPunchVars(t, 64<<10, 64<<10)
	var punches atomic.Int32
	f := newPunchFixture(t, 6, 1<<30, journalSegmentHooks{punchFile: func(file *os.File, off, n int64) error {
		punches.Add(1)
		return punchJournalFile(file, off, n)
	}})
	f.release(punchTestGroupA)
	f.store.punchPass() // the worker's pass, run here so its end is known
	require.Zero(t, punches.Load(), "used is far below a quarter of the quota")
	require.Zero(t, f.store.punch.passes.Load())

	// The dirty marks survive, so crossing the quarter line starts the work.
	require.NoError(t, f.store.quota.reserve(300<<20))
	f.store.startPunchWorker()
	f.store.wakePunch()
	require.Eventually(t, func() bool { return punches.Load() > 0 }, time.Second, 2*time.Millisecond)
	require.Eventually(t, func() bool { return f.store.punch.syncs.Load() > 0 }, time.Second, 2*time.Millisecond)
}

func TestPunchUnsupportedDisablesWorker(t *testing.T) {
	setPunchVars(t, 64<<10, 64<<10)
	var punches atomic.Int32
	f := newPunchFixture(t, 6, 0, journalSegmentHooks{punchFile: func(*os.File, int64, int64) error {
		punches.Add(1)
		return errors.Join(errJournalPunchUnsupported, errors.New("not on this volume"))
	}})
	before := f.used()
	f.store.startPunchWorker()
	f.release(punchTestGroupA)
	require.Eventually(t, f.store.punchOff.Load, 10*time.Second, 2*time.Millisecond)
	f.store.stopPunchWorker() // returns once the worker's last pass is over
	f.store.punchFull.Store(true)
	f.store.punchPass() // a pass the worker would run on its next wake
	require.Equal(t, int32(1), punches.Load(), "a disabled worker punches nothing more")
	require.Zero(t, f.store.punch.failures.Load(), "unsupported is not a failure")
	require.NoError(t, f.failure(), "an unsupported filesystem does not fail the journal")
	require.Zero(t, f.punchingRanges())
	require.Equal(t, before, f.used())
}

func TestPunchErrorDisablesWorker(t *testing.T) {
	setPunchVars(t, 64<<10, 64<<10)
	f := newPunchFixture(t, 6, 0, journalSegmentHooks{punchFile: func(*os.File, int64, int64) error {
		return errors.New("punch refused")
	}})
	before := f.used()
	f.store.startPunchWorker()
	f.release(punchTestGroupA)
	// The worker turns itself off mid-pass and drops the pass's fences at its
	// end, so the pass is over only once both hold.
	require.Eventually(t, func() bool { return f.store.punchOff.Load() && f.punchingRanges() == 0 },
		time.Second, 2*time.Millisecond, "the worker turned off and released its fences")
	require.Equal(t, uint64(1), f.store.punch.failures.Load())
	require.NoError(t, f.failure(), "only dead bytes were involved")
	require.Equal(t, before, f.used())
}

func TestPunchSyncFailureFailsStorage(t *testing.T) {
	setPunchVars(t, 64<<10, 64<<10)
	syncErr := errors.New("sync of punched file failed")
	f := newPunchFixture(t, 6, 0, journalSegmentHooks{syncPunched: func(*os.File) error { return syncErr }})
	before, charges := f.used(), f.sealedCharges()
	f.store.startPunchWorker()
	f.release(punchTestGroupA)
	require.Eventually(t, func() bool { return f.failure() != nil }, time.Second, 2*time.Millisecond)
	require.ErrorIs(t, f.failure(), syncErr)
	require.Equal(t, before, f.used(), "an unsynced punch frees nothing")
	require.Equal(t, charges, f.sealedCharges())
	require.Zero(t, f.punchingRanges())
	_, err := retainForTest(f.store, f.spans[punchTestGroupB][0])
	require.ErrorIs(t, err, syncErr, "a failed journal refuses new leases")
}

func TestPunchWorkerNeverReleasesUnsyncedFrees(t *testing.T) {
	setPunchVars(t, 64<<10, 1<<40)
	var syncs atomic.Int32
	f := newPunchFixture(t, 6, 1<<30, journalSegmentHooks{syncPunched: func(file *os.File) error {
		syncs.Add(1)
		return syncPunchedFile(file)
	}})
	// Stand in for a journal at a quarter of its quota, below the alarm band.
	require.NoError(t, f.store.quota.reserve(300<<20))
	before, charges := f.used(), f.sealedCharges()
	f.release(punchTestGroupA)

	f.store.punchPass()
	allocated := f.allocated()
	for id, charge := range charges {
		require.Less(t, allocated[id], charge, "extent %d was punched", id)
	}
	require.Zero(t, syncs.Load())
	require.Equal(t, before, f.used(), "no sync has covered the punches, so nothing is released")
	require.Equal(t, charges, f.sealedCharges())
	require.NotZero(t, f.store.punch.bytes.Load())
	require.Zero(t, f.store.punch.syncs.Load())

	// Once enough is pending to sync, the next pass syncs and releases exactly
	// what the files no longer allocate.
	punchSyncBytes = 1
	f.store.punchPass()
	require.Equal(t, int32(len(charges)), syncs.Load(), "one sync per extent")
	var freed int64
	for id, charge := range charges {
		freed += charge - allocated[id]
	}
	require.Equal(t, before-freed, f.used())
	require.Equal(t, allocated, f.sealedCharges())
	require.Equal(t, uint64(len(charges)), f.store.punch.syncs.Load())

	// Nothing is pending any more, so a further pass does nothing.
	f.store.punchPass()
	require.Equal(t, int32(len(charges)), syncs.Load())
	require.Equal(t, before-freed, f.used())
}

func TestPunchWorkerSyncsSmallFreesUnderPressure(t *testing.T) {
	setPunchVars(t, 64<<10, 1<<40)
	f := newPunchFixture(t, 6, 0, journalSegmentHooks{}) // a tiny quota is always in the alarm band
	before := f.used()
	f.release(punchTestGroupA)
	f.store.punchPass()
	require.Less(t, f.used(), before, "under pressure a small free is synced and released")
	require.Equal(t, uint64(6), f.store.punch.syncs.Load())
	require.Equal(t, f.allocated(), f.sealedCharges())
	requireQuotaMatchesCharges(t, f.store)
}

func TestPunchWorkerSkipsWhenDeadBytesAreFew(t *testing.T) {
	setPunchVars(t, 1<<30, 64<<10)
	var punches atomic.Int32
	f := newPunchFixture(t, 6, 0, journalSegmentHooks{punchFile: func(file *os.File, off, n int64) error {
		punches.Add(1)
		return punchJournalFile(file, off, n)
	}})
	f.release(punchTestGroupA)
	f.store.punchPass()
	require.Zero(t, punches.Load(), "fewer dead bytes than the floor")
	f.store.mu.RLock()
	dirty := len(f.store.dirtyExtents)
	f.store.mu.RUnlock()
	require.Equal(t, 6, dirty, "the extents stay dirty so the bytes keep counting")

	punchMinDeadBytes = 64 << 10
	f.store.punchPass()
	require.NotZero(t, punches.Load())
}

func TestPunchWorkerFullPassFindsDeadExtentsWithoutReleases(t *testing.T) {
	setPunchVars(t, 64<<10, 64<<10)
	f := newPunchFixture(t, 6, 0, journalSegmentHooks{holdReclaimForPins: true})
	f.release(punchTestGroupA)
	f.store.mu.Lock()
	clear(f.store.dirtyExtents)
	f.store.mu.Unlock()
	f.store.punchPass()
	require.Zero(t, f.store.punch.passes.Load(), "pins are not loaded yet")

	f.store.mu.Lock()
	f.store.pinsLoaded = true
	f.store.mu.Unlock()
	f.store.requestFullPunch()
	f.store.punchPass()
	require.NotZero(t, f.store.punch.passes.Load())
	require.Less(t, f.used(), int64(7)*f.extentBytes)
}

func TestPunchWorkerLifecycle(t *testing.T) {
	setPunchVars(t, 64<<10, 64<<10)
	(&journalSegmentStorage{}).wakePunch()
	(&journalSegmentStorage{}).stopPunchWorker()

	f := newPunchFixture(t, 2, 0, journalSegmentHooks{})
	f.store.startPunchWorker()
	f.store.wakePunch()
	f.store.wakePunch()
	f.store.stopPunchWorker()
	f.store.stopPunchWorker()
	select {
	case <-f.store.punchDone:
	default:
		t.Fatal("stop must wait for the worker to exit")
	}
	f.store.wakePunch()
	require.NoError(t, f.output.Close())
	require.NoError(t, f.output.Close())
}

func TestForcedSealFreedBytesUsesRemainingCharge(t *testing.T) {
	index, err := newJournalAppendIndex(map[uint64]*journalGroupState{})
	require.NoError(t, err)
	store := &journalSegmentStorage{
		pinsLoaded: true, end: 3000,
		manifest: journalSegmentManifest{extentBytes: 1000, extents: []journalSegmentExtent{
			{id: 1, base: 0, sealedBytes: 1000}, {id: 2, base: 1000, sealedBytes: 1000}, {id: 3, base: 2000},
		}},
		extentCharges: map[uint64]int64{1: 1000, 2: 150},
	}
	w := &journalSegmentOutput{store: store, index: index}
	require.Equal(t, int64(1000+150+1000), w.forcedSealFreedBytes(), "a punched extent frees only what it still charges")

	holdSpansForTest(t, store, 0, journalRetirementRange{group: 1, start: 10, end: 20})
	require.Equal(t, int64(150+1000), w.forcedSealFreedBytes(), "a held extent frees nothing")

	// The installed checkpoint owns entries of extent 1 that the fresh index
	// does not: the seal lets the punch free all but the held and pinned
	// bytes, a byte both held and pinned counted once.
	store.checkpointOwners = journalCheckpointOwnerSpans{1: {{start: 100, end: 200}}}
	store.pins = map[journalPinOwner]journalPinSet{
		{group: 1, name: "snap"}: {spans: []journalRetirementRange{{group: 1, start: 15, end: 40}, {group: 1, start: 900, end: 1000}}},
	}
	require.Equal(t, int64(1000-30-100+150+1000), w.forcedSealFreedBytes(), "a stale owner frees its unheld bytes")
	store.pins = map[journalPinOwner]journalPinSet{
		{group: 1, name: "snap"}: {spans: []journalRetirementRange{{group: 1, start: 0, end: 1000}}},
	}
	require.Equal(t, int64(150+1000), w.forcedSealFreedBytes(), "a stale owner over held bytes frees nothing")
}

// A quota whose alarm clear line sits under a quarter of the limit: usage
// between the two keeps the alarm raised, so the worker must still punch.
func TestPunchWorkerRunsInTheAlarmBand(t *testing.T) {
	setPunchVars(t, 64<<10, 64<<10)
	var punches atomic.Int32
	f := newPunchFixture(t, 6, 256<<20, journalSegmentHooks{punchFile: func(file *os.File, off, n int64) error {
		punches.Add(1)
		return punchJournalFile(file, off, n)
	}})
	q := f.store.quota
	_, clearLine := journalAlarmThresholds(q.limit, q.streams)
	require.Less(t, clearLine, q.limit/punchUsedDivisor, "the band exists at this quota")
	require.NoError(t, q.reserve(clearLine-f.used()))
	require.True(t, q.maintenanceDue(time.Now()), "usage sits in the alarm band")
	f.release(punchTestGroupA)
	f.store.punchPass() // the worker's pass, run here so its end is known
	require.NotZero(t, punches.Load(), "a pass in the alarm band punches the dead bytes")
	require.NotZero(t, f.store.punch.syncs.Load())
}

// punchProbe records the worker's syscalls and takes crash images of the node
// directory right after each punch, before its sync.
type punchProbe struct {
	dir    string
	mu     sync.Mutex
	images []string
	punch  int
	syncs  int
	err    error
}

func (p *punchProbe) hooks(t *testing.T) journalSegmentHooks {
	return journalSegmentHooks{
		punchFile: func(file *os.File, off, n int64) error {
			if err := punchJournalFile(file, off, n); err != nil {
				return err
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			p.punch++
			if len(p.images) == 0 { // the image right after the first punched range
				for range 100 {
					image := t.TempDir()
					ok, err := tryCopyPinDir(p.dir, image)
					if err != nil {
						p.err = err
						break
					}
					if ok {
						p.images = append(p.images, image)
						break
					}
				}
				if len(p.images) == 0 && p.err == nil {
					p.err = errors.New("no stable crash image")
				}
			}
			return nil
		},
		syncPunched: func(file *os.File) error {
			p.mu.Lock()
			p.syncs++
			p.mu.Unlock()
			return syncPunchedFile(file)
		},
	}
}

func (p *punchProbe) counts() (punches, syncs int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.punch, p.syncs
}

// A node that crashes after punching, before or after the sync, reopens with
// every pinned body intact and restores the same state.
func TestPunchedJournalReopensAndRestoresRefs(t *testing.T) {
	setPunchVars(t, 32<<10, 32<<10)
	env := newPinEnv(t, journalSegmentHooks{})
	extents := env.extents()
	tight := func(extent int, start, size int64) journalRetirementRange {
		return journalRetirementRange{start: extents[extent].base + start, end: extents[extent].base + start + size}
	}
	var refs []clusterproposal.BodyRef
	refs = append(refs, pinTestRefsFor(t, env.node, tight(0, 8192, 1024), 0, 300)...)
	refs = append(refs, pinTestRefsFor(t, env.node, tight(1, 4096, 1024), 0)...)
	env.checkpoint(0, refs)
	require.NoError(t, env.group.Close())
	require.NoError(t, env.node.close())

	probe := &punchProbe{dir: env.dir}
	node := openPinNode(t, env.dir, false, probe.hooks(t))
	t.Cleanup(func() { _ = node.close() })
	store := node.pinStore()
	original := newRefTestMachine()
	original.rawState = true
	group := openTestJournalGroup(t, node, refGroupConfig(node, env.groupID, original))
	require.Len(t, original.ids(), len(refs))
	require.False(t, churn(t, node, 12, false), "the pinned first extent must survive")
	require.Zero(t, manifestExtents(store)[0].base)

	// Put the journal at a quarter of its quota so the worker runs.
	store.quota.mu.Lock()
	store.quota.limit = store.quota.used * 3
	store.quota.mu.Unlock()
	store.wakePunch()
	require.Eventually(t, func() bool { _, syncs := probe.counts(); return syncs > 0 }, 5*time.Second, 5*time.Millisecond,
		"the worker never punched: %v", store.retentionStats(&store.punch))
	punches, _ := probe.counts()
	require.NotZero(t, punches)
	require.NoError(t, probe.err)
	original.bodiesReadable(t, node)
	requirePinnedRefsReadable(t, node, refs)

	// Held bytes are intact, the extent is sparse, and the quota matches it.
	allocated, err := allocatedExtentBytes(store.path(manifestExtents(store)[0].id))
	require.NoError(t, err)
	require.Less(t, allocated, int64(pinTestExtentBytes/2), "the dead bytes of the pinned extent are punched")
	requireNodeQuotaMatchesCharges(t, node)
	final := copyPinDir(t, env.dir)

	punched, err := os.ReadFile(filepath.Join(final, filepath.Base(store.path(manifestExtents(store)[0].id))))
	require.NoError(t, err)
	require.Equal(t, make([]byte, 48<<10), punched[16<<10:64<<10], "the dead bytes read as a hole")

	for name, image := range map[string]string{"after the first punch": probe.images[0], "after the sync": final} {
		t.Run(name, func(t *testing.T) {
			crashed := openPinNode(t, image, false, journalSegmentHooks{})
			t.Cleanup(func() { _ = crashed.close() })
			requirePinnedRefsReadable(t, crashed, refs)
			restored := newRefTestMachine()
			restored.rawState = true
			restoredGroup := openTestJournalGroup(t, crashed, refGroupConfig(crashed, env.groupID, restored))
			require.Equal(t, original.ids(), restored.ids())
			restored.bodiesReadable(t, crashed)
			require.Equal(t, node.groups[env.groupID].snapshot.name, crashed.groups[env.groupID].snapshot.name)
			require.NoError(t, restoredGroup.Close())
		})
	}
	require.NoError(t, group.Close())
}
