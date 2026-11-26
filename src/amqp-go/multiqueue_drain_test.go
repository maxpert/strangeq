package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	mqDrainIdentityBytes = 16
	mqDrainIdentityMagic = uint32(0x42304452) // "B0DR"
	mqMissingSampleLimit = 8
)

// mqDrainIdentity names one publication without a shared producer-side
// counter. A producer advances seq only after Publish returns nil, so its
// frozen successful target is the prefix [0, successCount).
type mqDrainIdentity struct {
	queue    uint16
	producer uint16
	seq      uint64
}

func mqEncodeDrainIdentity(body []byte, id mqDrainIdentity) {
	if len(body) < mqDrainIdentityBytes {
		return
	}
	binary.BigEndian.PutUint32(body[0:4], mqDrainIdentityMagic)
	binary.BigEndian.PutUint16(body[4:6], id.queue)
	binary.BigEndian.PutUint16(body[6:8], id.producer)
	binary.BigEndian.PutUint64(body[8:16], id.seq)
}

func mqDecodeDrainIdentity(body []byte) (mqDrainIdentity, bool) {
	if len(body) < mqDrainIdentityBytes || binary.BigEndian.Uint32(body[0:4]) != mqDrainIdentityMagic {
		return mqDrainIdentity{}, false
	}
	return mqDrainIdentity{
		queue:    binary.BigEndian.Uint16(body[4:6]),
		producer: binary.BigEndian.Uint16(body[6:8]),
		seq:      binary.BigEndian.Uint64(body[8:16]),
	}, true
}

type mqDrainTarget struct {
	queue           uint16
	successPrefixes []uint64
	total           int64
}

func newMQDrainTarget(queue uint16, prefixes []uint64) mqDrainTarget {
	target := mqDrainTarget{queue: queue, successPrefixes: append([]uint64(nil), prefixes...)}
	for _, prefix := range target.successPrefixes {
		target.total += int64(prefix)
	}
	return target
}

func (t mqDrainTarget) contains(id mqDrainIdentity) bool {
	return id.queue == t.queue && int(id.producer) < len(t.successPrefixes) && id.seq < t.successPrefixes[id.producer]
}

// mqObservedIdentities retains observations that can precede publisher target
// updates. FreezeTarget installs the immutable successful-publish target under
// the same lock as Add, making ExpectedCount an exact, monotonic inclusion
// count rather than a raw-delivery cardinality.
type mqObservedIdentities struct {
	mu                     sync.Mutex
	seen                   map[mqDrainIdentity]struct{}
	target                 *mqDrainTarget
	expectedObserved       int64
	changed                chan<- struct{}
	beforeExpectedSnapshot func(*mqObservedIdentities) // test seam; invoked with mu held
}

func newMQObservedIdentities(changed chan<- struct{}) *mqObservedIdentities {
	return &mqObservedIdentities{
		seen:    make(map[mqDrainIdentity]struct{}),
		changed: changed,
	}
}

func (s *mqObservedIdentities) Add(id mqDrainIdentity) bool {
	s.mu.Lock()
	if _, duplicate := s.seen[id]; duplicate {
		s.mu.Unlock()
		return false
	}
	s.seen[id] = struct{}{}
	if s.target != nil && s.target.contains(id) {
		s.expectedObserved++
	}
	s.mu.Unlock()
	if s.changed != nil {
		select {
		case s.changed <- struct{}{}:
		default:
		}
	}
	return true
}

func (s *mqObservedIdentities) FreezeTarget(target mqDrainTarget) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.target = &target
	s.expectedObserved = 0
	for id := range s.seen {
		if target.contains(id) {
			s.expectedObserved++
		}
	}
}

func (s *mqObservedIdentities) ExpectedCount() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expectedObserved
}

func (s *mqObservedIdentities) expectedSnapshot(limit int) (int64, []mqDrainIdentity) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.beforeExpectedSnapshot != nil {
		s.beforeExpectedSnapshot(s)
	}
	if s.target == nil || limit <= 0 {
		return s.expectedObserved, nil
	}
	missing := make([]mqDrainIdentity, 0, limit)
	for producer, prefix := range s.target.successPrefixes {
		for seq := uint64(0); seq < prefix && len(missing) < limit; seq++ {
			id := mqDrainIdentity{queue: s.target.queue, producer: uint16(producer), seq: seq}
			if _, ok := s.seen[id]; !ok {
				missing = append(missing, id)
			}
		}
		if len(missing) == limit {
			break
		}
	}
	return s.expectedObserved, missing
}

func (s *mqObservedIdentities) MissingSample(limit int) []mqDrainIdentity {
	_, missing := s.expectedSnapshot(limit)
	return missing
}

// mqObserveDrainBody rejects identities outside the consumer's queue and
// producer namespace. Successful-prefix membership is deliberately evaluated
// only after publisher join and target freeze.
func mqObserveDrainBody(observed *mqObservedIdentities, queue uint16, producers int, body []byte) bool {
	id, ok := mqDecodeDrainIdentity(body)
	if !ok || id.queue != queue || int(id.producer) >= producers {
		return false
	}
	return observed.Add(id)
}

// mqAckAndObserve records an identity only after the delivery Ack succeeds.
func mqAckAndObserve(ack func() error, observed *mqObservedIdentities, queue uint16, producers int, body []byte) error {
	if err := ack(); err != nil {
		return err
	}
	mqObserveDrainBody(observed, queue, producers, body)
	return nil
}

type mqDrainVerdict int

const (
	mqDrainContinue mqDrainVerdict = iota
	mqDrainDone
	mqDrainStalled
)

type mqDrainSnapshot struct {
	verdict             mqDrainVerdict
	observed            int64
	target              int64
	missing             int64
	missingSample       []mqDrainIdentity
	inactivity          time.Duration
	inactivityThreshold time.Duration
	maxExpectedGap      time.Duration
}

// mqDrainState has no total deadline. Its injected elapsed time measures only
// inactivity since the last newly observed identity in the frozen target.
type mqDrainState struct {
	target              mqDrainTarget
	observed            *mqObservedIdentities
	window              time.Duration
	initialized         bool
	lastCount           int64
	lastProgress        time.Duration
	maxExpectedGap      time.Duration
	beforeStallSnapshot func() // deterministic test seam for the cheap-count/final-snapshot interleaving
}

func newMQDrainState(target mqDrainTarget, observed *mqObservedIdentities, window time.Duration) *mqDrainState {
	observed.FreezeTarget(target)
	return &mqDrainState{target: target, observed: observed, window: window}
}

// Observe takes a fresh exact-target snapshot on every call. In particular, a
// timer firing cannot report a stale stall: if the expected missing set shrank,
// this call records progress and resets the inactivity baseline first.
func (s *mqDrainState) Observe(elapsed time.Duration) mqDrainSnapshot {
	count := s.observed.ExpectedCount()
	if !s.initialized {
		s.initialized = true
		s.lastCount = count
		s.lastProgress = elapsed
		if count >= s.target.total {
			return s.snapshot(mqDrainDone, elapsed, count)
		}
		return s.snapshot(mqDrainContinue, elapsed, count)
	}
	if count > s.lastCount {
		gap := elapsed - s.lastProgress
		if gap > s.maxExpectedGap {
			s.maxExpectedGap = gap
		}
		s.lastCount = count
		s.lastProgress = elapsed
		if count >= s.target.total {
			return s.snapshot(mqDrainDone, elapsed, count)
		}
		return s.snapshot(mqDrainContinue, elapsed, count)
	}
	if count >= s.target.total {
		return s.snapshot(mqDrainDone, elapsed, count)
	}
	if elapsed-s.lastProgress >= s.window {
		if s.beforeStallSnapshot != nil {
			s.beforeStallSnapshot()
		}
		// Count, completion, and missing evidence come from one lock acquisition.
		// This is the linearization point for a possible stalled verdict.
		freshCount, missingSample := s.observed.expectedSnapshot(mqMissingSampleLimit)
		if freshCount > s.lastCount {
			gap := elapsed - s.lastProgress
			if gap > s.maxExpectedGap {
				s.maxExpectedGap = gap
			}
			s.lastCount = freshCount
			s.lastProgress = elapsed
			if freshCount >= s.target.total {
				return s.snapshot(mqDrainDone, elapsed, freshCount)
			}
			return s.snapshot(mqDrainContinue, elapsed, freshCount)
		}
		if freshCount >= s.target.total {
			return s.snapshot(mqDrainDone, elapsed, freshCount)
		}
		snapshot := s.snapshot(mqDrainStalled, elapsed, freshCount)
		snapshot.missingSample = missingSample
		return snapshot
	}
	return s.snapshot(mqDrainContinue, elapsed, count)
}

func (s *mqDrainState) snapshot(verdict mqDrainVerdict, elapsed time.Duration, count int64) mqDrainSnapshot {
	return mqDrainSnapshot{
		verdict:             verdict,
		observed:            count,
		target:              s.target.total,
		missing:             s.target.total - count,
		inactivity:          elapsed - s.lastProgress,
		inactivityThreshold: s.window,
		maxExpectedGap:      s.maxExpectedGap,
	}
}

func (s *mqDrainState) RemainingInactivity(elapsed time.Duration) time.Duration {
	remaining := s.window - (elapsed - s.lastProgress)
	if remaining < 0 {
		return 0
	}
	return remaining
}

func mqDrainDiagnostic(queue string, snapshot mqDrainSnapshot) string {
	return fmt.Sprintf("queue %s STALLED with %d expected identities still missing: observed=%d target=%d "+
		"missing sample=%v inactivity=%s threshold=%s", queue, snapshot.missing, snapshot.observed,
		snapshot.target, snapshot.missingSample, snapshot.inactivity, snapshot.inactivityThreshold)
}

// mqCheckBeforePublisherJoin preserves liveness attribution when a publisher is
// wedged: a failing frozen-window check returns without invoking the join.
func mqCheckBeforePublisherJoin(check func() error, wait func()) error {
	if err := check(); err != nil {
		return err
	}
	wait()
	return nil
}

// mqFreezePublisherTargets is deliberately seam-injected: waiting happens
// before the first prefix load, so the frozen target cannot race a publisher's
// post-Publish successful-count update.
func mqFreezePublisherTargets(wait func(), queues, producers int, load func(queue, producer int) uint64) []mqDrainTarget {
	wait()
	targets := make([]mqDrainTarget, queues)
	for queue := 0; queue < queues; queue++ {
		prefixes := make([]uint64, producers)
		for producer := 0; producer < producers; producer++ {
			prefixes[producer] = load(queue, producer)
		}
		targets[queue] = newMQDrainTarget(uint16(queue), prefixes)
	}
	return targets
}

func mqValidatePublisherTargets(targets []mqDrainTarget, published []int64, expectedProducers int) error {
	if len(targets) != len(published) {
		return fmt.Errorf("publisher target count %d does not match result count %d", len(targets), len(published))
	}
	for queue, target := range targets {
		if target.queue != uint16(queue) {
			return fmt.Errorf("queue %d target namespace is %d", queue, target.queue)
		}
		if len(target.successPrefixes) != expectedProducers {
			return fmt.Errorf("queue %d producer prefix count %d does not match expected %d",
				queue, len(target.successPrefixes), expectedProducers)
		}
		if target.total != published[queue] {
			return fmt.Errorf("queue %d target total %d does not match published total %d",
				queue, target.total, published[queue])
		}
		if target.total == 0 {
			return fmt.Errorf("queue %d target total is zero", queue)
		}
		for producer, prefix := range target.successPrefixes {
			if prefix == 0 {
				return fmt.Errorf("queue %d producer %d successful prefix is zero", queue, producer)
			}
		}
	}
	return nil
}

func mqIdentityBody(id mqDrainIdentity) []byte {
	body := make([]byte, mqDrainIdentityBytes)
	mqEncodeDrainIdentity(body, id)
	return body
}

func TestDrainStateRequiresEveryExpectedIdentity(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	target := newMQDrainTarget(0, []uint64{2})
	expected0 := mqDrainIdentity{queue: 0, producer: 0, seq: 0}
	expected1 := mqDrainIdentity{queue: 0, producer: 0, seq: 1}
	observed.Add(expected0)
	observed.Add(mqDrainIdentity{queue: 0, producer: 0, seq: 2}) // failed/out-of-prefix cannot substitute
	state := newMQDrainState(target, observed, time.Second)
	observed.Add(expected0)                                      // duplicate after freeze cannot substitute
	observed.Add(mqDrainIdentity{queue: 1, producer: 0, seq: 1}) // wrong queue cannot substitute

	first := state.Observe(0)
	require.Equal(t, mqDrainContinue, first.verdict,
		"duplicate and out-of-prefix identities must not substitute for a missing target identity")
	require.Equal(t, []mqDrainIdentity{expected1}, observed.MissingSample(8),
		"the exact expected identity, not merely a cardinality, must remain missing")
	observed.Add(expected1)
	require.Equal(t, mqDrainDone, state.Observe(time.Hour).verdict,
		"observing the final expected identity must complete exact set inclusion")
}

func TestDrainTargetUsesExactProducerPrefix(t *testing.T) {
	target := newMQDrainTarget(0, []uint64{1, 2})
	require.True(t, target.contains(mqDrainIdentity{queue: 0, producer: 1, seq: 1}),
		"producer 1 sequence 1 must use producer 1's successful prefix")
	require.False(t, target.contains(mqDrainIdentity{queue: 0, producer: 0, seq: 1}),
		"producer 0 sequence 1 must remain outside producer 0's shorter successful prefix")
}

func TestIdentityNamespacesQueueAndProducer(t *testing.T) {
	ids := []mqDrainIdentity{
		{queue: 0, producer: 0, seq: 7},
		{queue: 0, producer: 1, seq: 7},
		{queue: 1, producer: 0, seq: 7},
	}
	decoded := make(map[mqDrainIdentity]struct{})
	for _, id := range ids {
		body := mqIdentityBody(id)
		got, ok := mqDecodeDrainIdentity(body)
		require.True(t, ok)
		decoded[got] = struct{}{}
	}
	require.Len(t, decoded, len(ids),
		"queue and producer namespaces must remain distinct even at the same local sequence")
}

func TestDrainIdentityRejectsInvalidMagic(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	target := newMQDrainTarget(0, []uint64{1})
	state := newMQDrainState(target, observed, time.Second)
	body := mqIdentityBody(mqDrainIdentity{queue: 0, producer: 0, seq: 0})
	binary.BigEndian.PutUint32(body[0:4], mqDrainIdentityMagic+1)

	require.False(t, mqObserveDrainBody(observed, 0, 1, body),
		"a full-length identity with invalid magic must be rejected")
	require.Equal(t, int64(0), observed.ExpectedCount(),
		"invalid magic must not record expected progress")
	require.Equal(t, mqDrainContinue, state.Observe(0).verdict,
		"invalid magic must not complete the frozen target")
}

func TestDrainStateFirstObservationEstablishesBaseline(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	state := newMQDrainState(newMQDrainTarget(0, []uint64{1}), observed, 5*time.Second)
	require.Equal(t, mqDrainContinue, state.Observe(100*time.Second).verdict,
		"the first observation establishes the baseline even beyond the inactivity window")
	require.Equal(t, mqDrainContinue, state.Observe(101*time.Second).verdict,
		"inactivity must be measured from the explicit first observation, not duration zero")
}

func TestDrainStateFirstObservationReturnsDoneWhenAlreadyComplete(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	observed.Add(mqDrainIdentity{queue: 0, producer: 0, seq: 0})
	state := newMQDrainState(newMQDrainTarget(0, []uint64{1}), observed, 5*time.Second)

	snapshot := state.Observe(100 * time.Second)
	require.Equal(t, mqDrainDone, snapshot.verdict,
		"the first observation must immediately report an already-complete target")
	require.Equal(t, int64(1), snapshot.observed)
	require.Zero(t, snapshot.missing)
}

func TestDrainStateContinuedExpectedProgressNeverFails(t *testing.T) {
	const targetCount = 500
	observed := newMQObservedIdentities(nil)
	state := newMQDrainState(newMQDrainTarget(0, []uint64{targetCount}), observed, 5*time.Second)
	require.Equal(t, mqDrainContinue, state.Observe(100*time.Second).verdict)
	for seq := uint64(0); seq < targetCount-1; seq++ {
		observed.Add(mqDrainIdentity{queue: 0, producer: 0, seq: seq})
		elapsed := 104*time.Second + time.Duration(seq)*4*time.Second
		require.Equalf(t, mqDrainContinue, state.Observe(elapsed).verdict,
			"continued expected progress must return exactly CONTINUE at seq=%d elapsed=%s, even far past former total bounds", seq, elapsed)
		if seq == 0 {
			require.Equal(t, mqDrainContinue, state.Observe(elapsed+4*time.Second).verdict,
				"expected progress must reset, not merely bypass, the inactivity baseline")
		}
	}
	observed.Add(mqDrainIdentity{queue: 0, producer: 0, seq: targetCount - 1})
	require.Equal(t, mqDrainDone, state.Observe(40*time.Hour).verdict)
}

func TestDrainStateIgnoresNonProgress(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	state := newMQDrainState(newMQDrainTarget(0, []uint64{1, 1}), observed, 5*time.Second)
	require.Equal(t, mqDrainContinue, state.Observe(10*time.Second).verdict)

	expected := mqDrainIdentity{queue: 0, producer: 0, seq: 0}
	observed.Add(expected)
	require.Equal(t, mqDrainContinue, state.Observe(11*time.Second).verdict)

	duplicate := mqObserveDrainBody(observed, 0, 2, mqIdentityBody(expected))
	malformed := mqObserveDrainBody(observed, 0, 2, []byte{1, 2, 3})
	wrongQueue := mqObserveDrainBody(observed, 0, 2, mqIdentityBody(mqDrainIdentity{queue: 1, producer: 0, seq: 0}))
	wrongProducer := mqObserveDrainBody(observed, 0, 2, mqIdentityBody(mqDrainIdentity{queue: 0, producer: 2, seq: 0}))
	failedPrefix := mqObserveDrainBody(observed, 0, 2, mqIdentityBody(mqDrainIdentity{queue: 0, producer: 0, seq: 1}))
	if duplicate || malformed || wrongQueue || wrongProducer || !failedPrefix {
		t.Fatalf("non-progress classification wrong: duplicate=%v malformed=%v wrongQueue=%v wrongProducer=%v failedPrefixRecorded=%v",
			duplicate, malformed, wrongQueue, wrongProducer, failedPrefix)
	}
	snapshot := state.Observe(16 * time.Second)
	require.Equal(t, mqDrainStalled, snapshot.verdict,
		"duplicate, malformed, wrong namespace, and failed-prefix observations must not reset expected progress")
}

func TestDrainStateStallsAtExactInactivityBoundary(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	state := newMQDrainState(newMQDrainTarget(0, []uint64{2}), observed, 5*time.Second)
	state.Observe(20 * time.Second)
	observed.Add(mqDrainIdentity{queue: 0, producer: 0, seq: 0})
	require.Equal(t, mqDrainContinue, state.Observe(21*time.Second).verdict)
	require.Equal(t, mqDrainContinue, state.Observe(21*time.Second+5*time.Second-time.Nanosecond).verdict)
	require.Equal(t, mqDrainStalled, state.Observe(26*time.Second).verdict,
		"a non-empty expected remainder must stall at the exact inactivity boundary")
}

func TestDrainStateRemainingInactivity(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	state := newMQDrainState(newMQDrainTarget(0, []uint64{2}), observed, 5*time.Second)
	state.Observe(10 * time.Second)
	require.Equal(t, 5*time.Second, state.RemainingInactivity(10*time.Second),
		"the initial observation must start a full inactivity window")

	observed.Add(mqDrainIdentity{queue: 0, producer: 0, seq: 0})
	state.Observe(12 * time.Second)
	require.Equal(t, 5*time.Second, state.RemainingInactivity(12*time.Second),
		"expected progress must reset the remaining inactivity window")
	require.Equal(t, time.Nanosecond, state.RemainingInactivity(17*time.Second-time.Nanosecond))
	require.Zero(t, state.RemainingInactivity(17*time.Second),
		"remaining inactivity must be zero at the boundary")
	require.Zero(t, state.RemainingInactivity(18*time.Second),
		"remaining inactivity must remain clamped at zero after the boundary")
}

func TestDrainStateTimerSnapshotResetsForQueuedProgress(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	state := newMQDrainState(newMQDrainTarget(0, []uint64{2}), observed, 5*time.Second)
	state.Observe(0)
	// This expected observation is already recorded when the old timer fires.
	// Observe must take a fresh snapshot and reset instead of using timer age.
	observed.Add(mqDrainIdentity{queue: 0, producer: 0, seq: 0})
	require.Equal(t, mqDrainContinue, state.Observe(5*time.Second).verdict,
		"fresh expected progress at a queued timer boundary must reset inactivity")
}

func TestExpectedSnapshotCountAndSampleShareLinearizationPoint(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	observed.FreezeTarget(newMQDrainTarget(0, []uint64{2}))
	observed.beforeExpectedSnapshot = func(locked *mqObservedIdentities) {
		id := mqDrainIdentity{queue: 0, producer: 0, seq: 0}
		locked.seen[id] = struct{}{}
		locked.expectedObserved++
		locked.beforeExpectedSnapshot = nil
	}

	count, missing := observed.expectedSnapshot(mqMissingSampleLimit)
	require.Equal(t, int64(1), count,
		"snapshot count must include the identity update at its linearization point")
	require.Equal(t, []mqDrainIdentity{{queue: 0, producer: 0, seq: 1}}, missing,
		"snapshot missing evidence must describe the same identity set as its count")
}

func TestDrainStateRechecksAtomicSnapshotBeforeStall(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	state := newMQDrainState(newMQDrainTarget(0, []uint64{1}), observed, 5*time.Second)
	state.Observe(0)
	state.beforeStallSnapshot = func() {
		observed.Add(mqDrainIdentity{queue: 0, producer: 0, seq: 0})
	}

	snapshot := state.Observe(5 * time.Second)
	require.Equal(t, mqDrainDone, snapshot.verdict,
		"progress between the cheap count and final stall snapshot must complete instead of reporting stale failure")
	require.Equal(t, int64(1), snapshot.observed)
	require.Zero(t, snapshot.missing)
	require.Empty(t, snapshot.missingSample)
}

func TestDrainFailureDiagnostic(t *testing.T) {
	snapshot := mqDrainSnapshot{
		verdict:             mqDrainStalled,
		observed:            2,
		target:              4,
		missing:             2,
		missingSample:       []mqDrainIdentity{{queue: 1, producer: 2, seq: 3}},
		inactivity:          61 * time.Second,
		inactivityThreshold: 60 * time.Second,
	}
	msg := mqDrainDiagnostic("mq-q1", snapshot)
	for _, want := range []string{"mq-q1", "STALLED", "2 expected identities still missing", "observed=2 target=4", "missing sample=[{1 2 3}]", "inactivity=1m1s", "threshold=1m0s"} {
		require.Containsf(t, msg, want, "drain diagnostic missing %q: %s", want, msg)
	}
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "lost") || strings.Contains(lower, "never delivered") {
		t.Fatalf("stall diagnostic must not claim permanent loss: %s", msg)
	}
}

func TestLivenessCheckPrecedesPublisherJoin(t *testing.T) {
	livenessErr := errors.New("injected liveness failure")
	joined := false
	err := mqCheckBeforePublisherJoin(func() error {
		return livenessErr
	}, func() {
		joined = true
	})
	require.ErrorIs(t, err, livenessErr, "the frozen-window liveness error must be returned directly")
	require.False(t, joined,
		"publisher join must not run before a failing frozen-window liveness assertion")
}

func TestPublisherTargetFreezeWaitsForJoin(t *testing.T) {
	joined := false
	targets := mqFreezePublisherTargets(func() {
		joined = true
	}, 1, 1, func(_, _ int) uint64 {
		require.True(t, joined, "publisher target was loaded before all publisher goroutines joined")
		return 7
	})
	require.Equal(t, int64(7), targets[0].total,
		"target freeze must include the successful prefix published immediately before join")
}

func TestValidatePublisherTargets(t *testing.T) {
	tests := []struct {
		name      string
		targets   []mqDrainTarget
		published []int64
		wantError string
	}{
		{
			name:      "valid nonzero target",
			targets:   []mqDrainTarget{newMQDrainTarget(0, []uint64{2, 3})},
			published: []int64{5},
		},
		{
			name:      "target slice length",
			targets:   []mqDrainTarget{newMQDrainTarget(0, []uint64{2, 3})},
			published: []int64{5, 4},
			wantError: "publisher target count 1 does not match result count 2",
		},
		{
			name:      "wrong queue namespace",
			targets:   []mqDrainTarget{newMQDrainTarget(1, []uint64{2, 3})},
			published: []int64{5},
			wantError: "queue 0 target namespace is 1",
		},
		{
			name:      "wrong producer prefix length",
			targets:   []mqDrainTarget{newMQDrainTarget(0, []uint64{5})},
			published: []int64{5},
			wantError: "queue 0 producer prefix count 1 does not match expected 2",
		},
		{
			name:      "aggregate mismatch",
			targets:   []mqDrainTarget{newMQDrainTarget(0, []uint64{2, 3})},
			published: []int64{6},
			wantError: "queue 0 target total 5 does not match published total 6",
		},
		{
			name:      "zero target",
			targets:   []mqDrainTarget{newMQDrainTarget(0, []uint64{0, 0})},
			published: []int64{0},
			wantError: "queue 0 target total is zero",
		},
		{
			name:      "zero producer prefix",
			targets:   []mqDrainTarget{newMQDrainTarget(0, []uint64{5, 0})},
			published: []int64{5},
			wantError: "queue 0 producer 1 successful prefix is zero",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := mqValidatePublisherTargets(tt.targets, tt.published, 2)
			if tt.wantError == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tt.wantError)
		})
	}
}

func TestSuccessfulAckIsObservedExactlyOnce(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	observed.FreezeTarget(newMQDrainTarget(0, []uint64{1}))
	idBody := mqIdentityBody(mqDrainIdentity{queue: 0, producer: 0, seq: 0})
	ackCalls := 0
	ack := func() error {
		ackCalls++
		return nil
	}

	require.NoError(t, mqAckAndObserve(ack, observed, 0, 1, idBody))
	require.Equal(t, 1, ackCalls, "a successful delivery must be Acked exactly once")
	require.Equal(t, int64(1), observed.ExpectedCount(),
		"a nil Ack must record the expected identity exactly once")
}

func TestObservedIdentityChangeNotificationIsEdgeTriggered(t *testing.T) {
	changed := make(chan struct{}, 1)
	observed := newMQObservedIdentities(changed)
	id := mqDrainIdentity{queue: 0, producer: 0, seq: 0}

	require.True(t, observed.Add(id))
	select {
	case <-changed:
	default:
		t.Fatal("a new valid identity must emit a wake token")
	}
	require.False(t, observed.Add(id), "the second observation must be classified as a duplicate")
	select {
	case <-changed:
		t.Fatal("a duplicate identity must not emit another wake token")
	default:
	}
}

func TestFailedAckIsNotObserved(t *testing.T) {
	observed := newMQObservedIdentities(nil)
	target := newMQDrainTarget(0, []uint64{1})
	observed.FreezeTarget(target)
	ackErr := errors.New("injected ack failure")
	err := mqAckAndObserve(func() error { return ackErr }, observed, 0, 1,
		mqIdentityBody(mqDrainIdentity{queue: 0, producer: 0, seq: 0}))
	require.ErrorIs(t, err, ackErr, "the consumer must surface Ack failure")
	require.Equal(t, int64(0), observed.ExpectedCount(),
		"a delivery whose Ack failed must not be recorded as observed progress")
}
