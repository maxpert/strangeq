package clusterqueue

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func toVersion(t *testing.T, m *Machine, version uint8) {
	t.Helper()
	data, err := EncodeUpgradeMachine(version)
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, m.Apply(data)).Err())
	require.Equal(t, version, m.MachineVersion())
}

// custodyFix is a machine that holds one pending dead letter per body, every
// body journaled and cold, so each entry owns a span lease.
type custodyFix struct {
	t      *testing.T
	m      *Machine
	j      *fakeJournal
	ids    []uint64
	bodies [][]byte
}

func filled(size int, seed byte) []byte { return bytes.Repeat([]byte{seed}, size) }

func rejectBodies(t *testing.T, m *Machine, j *fakeJournal, name string, bodies [][]byte, wrap func(journalSource) io.ReaderAt) []uint64 {
	t.Helper()
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: name,
		QueueSpec: QueueSpec{Durable: true, DeadLetter: &DeadLetterPolicy{Exchange: "dlx"}}})
	require.NoError(t, declared.Err())
	session := QueueCommand{Kind: OpenQueueSession, Queue: name, Incarnation: declared.Queue.Incarnation, Session: 1,
		Owner: "consumer", Prefetch: uint32(len(bodies)), Deadline: deadLetterTestTime}
	require.NoError(t, apply(t, m, session).Err())
	var ids []uint64
	for _, body := range bodies {
		wire, err := EncodePublishCommand(name, declared.Queue.Incarnation, PublishRecord{Body: body})
		require.NoError(t, err)
		var source io.ReaderAt = j.source(wire)
		if wrap != nil {
			source = wrap(source.(journalSource))
		}
		require.NoError(t, mustDecode(t, applyWire(t, m, wire, source)).Err())
		session.Kind, session.Sequence, session.Attempt, session.RejectedAt = ClaimMessage, session.Sequence+1, 0, 0
		claimed := apply(t, m, session)
		require.NoError(t, claimed.Err())
		session.Kind, session.Sequence = DropMessage, session.Sequence+1
		session.Attempt, session.RejectedAt = claimed.Result.Delivery.Attempt, deadLetterTestTime
		require.NoError(t, apply(t, m, session).Err())
		ids = append(ids, m.state.LastDeadLetter)
	}
	return ids
}

// newCustodyFix builds count bodies of size bytes at the given machine
// version. When plan is not empty every entry is planned for it.
func newCustodyFix(t *testing.T, version uint8, count, size int, plan ...string) *custodyFix {
	t.Helper()
	sizes := make([]int, count)
	for i := range sizes {
		sizes[i] = size
	}
	return newCustodyFixSizes(t, version, sizes, plan...)
}

func newCustodyFixSizes(t *testing.T, version uint8, sizes []int, plan ...string) *custodyFix {
	t.Helper()
	f := &custodyFix{t: t, m: &Machine{}, j: &fakeJournal{}}
	toVersion(t, f.m, version)
	for i, size := range sizes {
		f.bodies = append(f.bodies, filled(size, byte(i+1)))
	}
	f.ids = rejectBodies(t, f.m, f.j, "src", f.bodies, nil)
	if len(plan) != 0 {
		for _, id := range f.ids {
			require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Plan: plan}))
		}
	}
	return f
}

// update applies one kind 23 batch and returns its applied bitmap.
func (f *custodyFix) update(updates ...DeadLetterUpdate) uint64 {
	f.t.Helper()
	data, err := EncodeDeadLetterUpdates(updates)
	require.NoError(f.t, err)
	reply := mustDecode(f.t, f.m.Apply(data))
	require.NoError(f.t, reply.Err())
	return reply.DeadLetterApplied
}

func (f *custodyFix) entry(i int) pendingDeadLetter { return f.m.state.DeadLetters[f.ids[i]] }

func (f *custodyFix) page() DeadLetterPage {
	f.t.Helper()
	encode, _, _ := f.m.CaptureDeadLetterPage(0, 0)
	wire, err := encode()
	require.NoError(f.t, err)
	page, err := DecodeDeadLetterPage(wire)
	require.NoError(f.t, err)
	return page
}

func (f *custodyFix) borrow(items ...BorrowedBodyItem) []BorrowedBody {
	f.t.Helper()
	return captureBorrowed(f.t, f.m, items...)
}

func captureBorrowed(t *testing.T, m *Machine, items ...BorrowedBodyItem) []BorrowedBody {
	t.Helper()
	request, err := EncodeBorrowedBodyRequest(items)
	require.NoError(t, err)
	encode, _, err := m.CaptureBorrowedBodies(request)
	require.NoError(t, err)
	frame, err := encode()
	require.NoError(t, err)
	got, err := DecodeBorrowedBodies(frame, len(items))
	require.NoError(t, err)
	return got
}

func (f *custodyFix) requireNoLeak() {
	f.t.Helper()
	require.Equal(f.t, deleteCounters{}, deleteCountersOf(f.m))
	require.Zero(f.t, f.j.live(), "span leases must be released")
	require.Empty(f.t, f.m.state.deadLetterIDs)
	require.Empty(f.t, f.m.state.parkedIDs)
}

// requireRestoreRebuilds restores a capture of m into a fresh machine and
// requires the same bytes and the same derived lists.
func (f *custodyFix) requireRestoreRebuilds() {
	f.t.Helper()
	requireRestoreMatches(f.t, f.m, f.j)
	state, refs, _ := capture(f.t, f.m)
	fresh := &Machine{}
	require.NoError(f.t, fresh.RestoreRefs(state, refs, f.j.retain))
	require.True(f.t, slices.Equal(f.m.state.parkedIDs, fresh.state.parkedIDs), "%v vs %v", f.m.state.parkedIDs, fresh.state.parkedIDs)
	require.True(f.t, slices.Equal(f.m.state.deadLetterIDs, fresh.state.deadLetterIDs), "%v vs %v", f.m.state.deadLetterIDs, fresh.state.deadLetterIDs)
	require.Equal(f.t, f.m.HasDeadLetters(), fresh.HasDeadLetters())
	fresh.ReleaseJournalSources()
}

func TestLendFenceAndIdempotence(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 2, 40<<10, "a", "b")
	id := f.ids[0]
	planBytes := f.m.state.deadLetterPlanBytes

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))
	require.Equal(t, []string{"a"}, f.entry(0).Lent)
	require.Equal(t, []string{"a", "b"}, f.entry(0).Remaining, "a lend never touches Remaining")
	require.Equal(t, planBytes+9, f.m.state.deadLetterPlanBytes, "8+len(D) joins the plan budget")

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}), "a repeated lend is applied and changes nothing")
	require.Equal(t, []string{"a"}, f.entry(0).Lent)
	require.Equal(t, planBytes+9, f.m.state.deadLetterPlanBytes)

	require.Zero(t, f.update(DeadLetterUpdate{ID: id, Lend: "c"}), "a destination outside Remaining is not lent")
	require.Zero(t, f.update(DeadLetterUpdate{ID: 99, Lend: "a"}), "an unknown entry is not lent")
	require.Equal(t, []string{"a"}, f.entry(0).Lent)

	applied := f.update(DeadLetterUpdate{ID: id, Lend: "b"}, DeadLetterUpdate{ID: f.ids[1], Lend: "b"}, DeadLetterUpdate{ID: f.ids[1], Lend: "z"})
	require.EqualValues(t, 0b011, applied)
	require.Equal(t, []string{"a", "b"}, f.entry(0).Lent, "Lent stays sorted")
	require.Equal(t, []string{"b"}, f.entry(1).Lent)

	f.m.state.deadLetterPlanBytes = maxDeadLetterPlanBytes - 5
	require.Zero(t, f.update(DeadLetterUpdate{ID: f.ids[1], Lend: "a"}), "a lend past the 4 MiB plan budget is not applied")
	require.Equal(t, []string{"b"}, f.entry(1).Lent)
	require.EqualValues(t, maxDeadLetterPlanBytes-5, f.m.state.deadLetterPlanBytes)
}

func TestLendRefusesAnEntryThatNeedsAPlan(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10)
	require.Zero(t, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: "a"}), "Remaining is empty, so no destination is pending")
	require.Empty(t, f.entry(0).Lent)
}

func TestAuthorizeRefusesLentDestination(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, "a", "b")
	id := f.ids[0]
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Authorize: "a"}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))
	require.Zero(t, f.update(DeadLetterUpdate{ID: id, Authorize: "a"}), "a lent destination takes no copy")
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Authorize: "b"}), "other destinations are unaffected")
	require.Zero(t, f.update(DeadLetterUpdate{ID: id, Authorize: "z"}))

	old := newCustodyFix(t, MachineVersionRefMove, 1, 40<<10, "a", "b")
	require.EqualValues(t, 1, old.update(DeadLetterUpdate{ID: old.ids[0], Authorize: "a"}), "below version 3 Authorize is unchanged")
}

func TestReleaseFreesOnlyWhenNoPendingAndNoLent(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, "a", "b")
	id := f.ids[0]
	require.EqualValues(t, 0b11, f.update(DeadLetterUpdate{ID: id, Lend: "a"}, DeadLetterUpdate{ID: id, Lend: "b"}))
	require.EqualValues(t, 0b11, f.update(DeadLetterUpdate{ID: id, Completed: "a"}, DeadLetterUpdate{ID: id, Completed: "b"}))
	require.Empty(t, f.entry(0).Remaining)
	require.Equal(t, []string{"a", "b"}, f.entry(0).Lent)
	require.Equal(t, 1, f.j.live(), "completion alone must not free a lent body")
	require.Len(t, f.m.state.spanLeases, 1)

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Release: "a"}))
	require.Equal(t, []string{"b"}, f.entry(0).Lent)
	require.Equal(t, 1, f.j.live(), "one lender is still out")
	require.EqualValues(t, 9, f.m.state.deadLetterPlanBytes)

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Release: "b"}))
	require.Equal(t, 1, f.j.released, "exactly one lease release")
	require.Empty(t, f.m.state.spanLeases)
	require.Empty(t, f.m.state.DeadLetters)
	f.requireNoLeak()

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Release: "b"}), "a replayed release is applied and changes nothing")
	require.Equal(t, 1, f.j.released)
	f.requireNoLeak()
}

func TestReleaseNeverCompletesUnlentDestination(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 2, 40<<10, "a", "b")
	id := f.ids[0]
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Release: "b"}), "forged release for an unlent destination")
	require.Equal(t, []string{"a", "b"}, f.entry(0).Remaining, "Remaining is untouched")
	require.Equal(t, []string{"a"}, f.entry(0).Lent)
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[1], Release: "a"}))
	require.Equal(t, []string{"a", "b"}, f.entry(1).Remaining)

	before := f.m.state.deadLetterPlanBytes
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Release: "a"}), "a release proves the destination holds the message")
	require.Equal(t, []string{"b"}, f.entry(0).Remaining)
	require.Empty(t, f.entry(0).Lent)
	require.Equal(t, before-18, f.m.state.deadLetterPlanBytes, "both the Lent and the Remaining bytes are returned")
	require.Equal(t, 2, f.j.live(), "b is still owed, so the body stays")

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: 99, Release: "a"}), "an unknown entry is applied as a no-op")
	f.requireRestoreRebuilds()
}

func TestCompletedLentParksEntry(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, "a", "b")
	id := f.ids[0]
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Completed: "b"}))
	require.True(t, f.m.HasDeadLetters(), "a lent destination is still owed a kind 26 record")
	page := f.page()
	require.True(t, page.Lends)
	require.Len(t, page.Entries, 1)
	require.Equal(t, []string{"a"}, page.Entries[0].Remaining)
	require.Equal(t, []string{"a"}, page.Entries[0].Lent)

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Completed: "a"}))
	require.Empty(t, f.entry(0).Remaining)
	require.Equal(t, []string{"a"}, f.entry(0).Lent)
	require.Equal(t, []uint64{id}, f.m.state.parkedIDs)
	require.Empty(t, f.m.state.deadLetterIDs, "a parked entry leaves the sweep list")
	require.False(t, f.m.HasDeadLetters())
	require.Empty(t, f.page().Entries, "a parked entry is not in the page")
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Completed: "a"}), "a replayed completion is applied and changes nothing")
	require.Equal(t, 1, f.j.live())

	got := f.borrow(BorrowedBodyItem{DeadLetter: id, Queue: "a"})
	require.True(t, got[0].Found)
	require.Equal(t, f.bodies[0], got[0].Body, "the body stays readable for borrowers")
	f.requireRestoreRebuilds()

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Release: "a"}))
	f.requireNoLeak()
}

func TestPlanRefusedOnParkedEntry(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, "a")
	id := f.ids[0]
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Completed: "a"}))
	planBytes := f.m.state.deadLetterPlanBytes

	require.Zero(t, f.update(DeadLetterUpdate{ID: id, Plan: []string{"x"}}))
	require.Empty(t, f.entry(0).Remaining)
	require.Equal(t, []string{"a"}, f.entry(0).Lent)
	require.Equal(t, planBytes, f.m.state.deadLetterPlanBytes)
	require.False(t, f.m.HasDeadLetters())

	lending := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, "a")
	require.EqualValues(t, 1, lending.update(DeadLetterUpdate{ID: lending.ids[0], Lend: "a"}))
	require.Zero(t, lending.update(DeadLetterUpdate{ID: lending.ids[0], Plan: []string{"x"}}), "Remaining is not empty")
}

func TestCompletedUnlentFreesAsBefore(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, "a", "b")
	id := f.ids[0]
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Completed: "a"}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Completed: "b"}))
	f.requireNoLeak()
}

func TestCopyCreditExcludesLentSource(t *testing.T) {
	// Once the early copy credit is spent, a same-shard move into "t" may take
	// the final-copy credit only while no lender still holds the body:
	// completing it frees nothing otherwise.
	for _, lent := range []bool{false, true} {
		m := &Machine{}
		session := deadLetterSource(t, m)
		body := []byte("a source body")
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: body}).Err())
		session.Kind, session.Sequence = ClaimMessage, 1
		delivery := apply(t, m, session).Result.Delivery
		session.Kind, session.Sequence, session.Attempt, session.RejectedAt = DropMessage, 2, delivery.Attempt, deadLetterTestTime
		require.NoError(t, apply(t, m, session).Err())
		toVersion(t, m, MachineVersionCrossLend)

		const other, target = "other", "t"
		plan := []string{other, target}
		if lent {
			plan = []string{other, "remote", target}
		}
		deadLetterUpdate(t, m, DeadLetterUpdate{ID: 1, Plan: plan})
		declare := func(name string) QueueID {
			return apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: name, QueueSpec: QueueSpec{Durable: true}}).Queue.Incarnation
		}
		move := func(name string, incarnation QueueID) QueueResponse {
			wire, err := EncodeDeadLetterPublish(name, incarnation, 1, PublishRecord{Body: body})
			require.NoError(t, err)
			reply, err := DecodeResponse(m.Apply(wire))
			require.NoError(t, err)
			return reply
		}
		batch := func(updates ...DeadLetterUpdate) {
			data, err := EncodeDeadLetterUpdates(updates)
			require.NoError(t, err)
			require.EqualValues(t, 1<<len(updates)-1, mustDecode(t, m.Apply(data)).DeadLetterApplied)
		}
		if lent {
			batch(DeadLetterUpdate{ID: 1, Lend: "remote"})
		}
		require.NoError(t, move(other, declare(other)).Err())
		require.True(t, m.state.DeadLetters[1].Message.DeadLetterCopyUsed, "the early copy credit is spent")
		if lent {
			batch(DeadLetterUpdate{ID: 1, Completed: "remote"})
		}
		require.Equal(t, []string{target}, m.state.DeadLetters[1].Remaining)

		incarnation := declare(target)
		m.state.bodies = m.state.bodyCap() + maxDeadLetterReserve
		m.state.messages = m.state.messageCap()
		reply := move(target, incarnation)
		if lent {
			require.ErrorIs(t, reply.Err(), ErrCapacity, "completing the move frees nothing while a lender holds the body")
			require.Empty(t, m.state.Queues[target].Ready)
			require.True(t, m.state.DeadLetters[1].Message.ID != 0)
		} else {
			require.NoError(t, reply.Err())
			require.Len(t, m.state.Queues[target].Ready, 1)
		}
	}
}

func TestLendReleaseVersionGate(t *testing.T) {
	for _, version := range []uint8{MachineVersionIndexed, MachineVersionRefMove} {
		f := newCustodyFix(t, version, 1, 40<<10, "a", "b")
		id := f.ids[0]
		before := stateImage(t, f.m)
		require.Zero(t, f.update(DeadLetterUpdate{ID: id, Lend: "a"}), "version %d", version)
		require.Zero(t, f.update(DeadLetterUpdate{ID: id, Release: "a"}), "version %d", version)
		require.Zero(t, f.update(DeadLetterUpdate{ID: id, Release: "zz"}), "version %d: no completion fall-through", version)
		require.Empty(t, f.entry(0).Lent)
		require.Equal(t, before, stateImage(t, f.m), "version %d bytes are unchanged", version)
		require.Equal(t, []string{"a", "b"}, f.entry(0).Remaining)
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Authorize: "a"}))
		require.False(t, f.page().Lends, "version %d", version)
	}

	f := newCustodyFix(t, MachineVersionRefMove, 1, 40<<10, "a", "b")
	id := f.ids[0]
	before := stateImage(t, f.m)
	toVersion(t, f.m, MachineVersionCrossLend)
	require.True(t, f.page().Lends)
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}), "version 3 applies the lend")
	require.NotEqual(t, before, stateImage(t, f.m))

	for _, version := range []uint8{0, MachineVersionPushAssignments + 1, 255} {
		_, err := EncodeUpgradeMachine(version)
		require.ErrorIs(t, err, ErrInvalidCommand, "version %d", version)
	}
	frame, err := encodeFrame(struct {
		Kind           QueueCommandKind
		MachineVersion uint8
	}{UpgradeMachine, MachineVersionPushAssignments + 1}, nil)
	require.NoError(t, err)
	fresh := &Machine{}
	require.ErrorIs(t, mustDecode(t, fresh.Apply(frame)).Err(), ErrInvalidCommand)
	require.Zero(t, fresh.MachineVersion())
	toVersion(t, fresh, MachineVersionCrossLend)
}

// Only the batch kind carries Lend and Release. Kind 22 refuses them outright.
func TestSingleUpdateRejectsLendAndReleaseWithoutChangingState(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, "a")
	before := stateImage(t, f.m)
	for _, update := range []DeadLetterUpdate{{ID: f.ids[0], Lend: "a"}, {ID: f.ids[0], Release: "a"}} {
		_, err := EncodeCommand(QueueCommand{Kind: UpdateDeadLetter, DeadLetter: &update})
		require.ErrorIs(t, err, ErrInvalidCommand)
		forged := mustFrameCommand(t, QueueCommand{Kind: UpdateDeadLetter, DeadLetter: &update})
		require.ErrorIs(t, mustDecode(t, f.m.Apply(forged)).Err(), ErrInvalidCommand)
	}
	require.Equal(t, before, stateImage(t, f.m), "a refused update changes nothing")
}

func TestDeadLetterUpdateCarriesExactlyOneAction(t *testing.T) {
	for name, update := range map[string]DeadLetterUpdate{
		"lend":              {ID: 1, Lend: "a"},
		"release":           {ID: 1, Release: "a"},
		"authorize":         {ID: 1, Authorize: "a"},
		"completed":         {ID: 1, Completed: "a"},
		"plan":              {ID: 1, Plan: []string{"a"}},
		"unnamed lend":      {ID: 1, Lend: ""},
		"lend+release":      {ID: 1, Lend: "a", Release: "a"},
		"lend+authorize":    {ID: 1, Lend: "a", Authorize: "a"},
		"lend+completed":    {ID: 1, Lend: "a", Completed: "a"},
		"lend+plan":         {ID: 1, Lend: "a", Plan: []string{"a"}},
		"release+completed": {ID: 1, Release: "a", Completed: "a"},
		"release+plan":      {ID: 1, Release: "a", Plan: []string{"a"}},
		"release+authorize": {ID: 1, Release: "a", Authorize: "a"},
		"no id":             {Lend: "a"},
	} {
		_, err := EncodeDeadLetterUpdates([]DeadLetterUpdate{update})
		valid := name == "lend" || name == "release" || name == "authorize" || name == "completed" || name == "plan"
		if valid {
			require.NoError(t, err, name)
		} else {
			require.ErrorIs(t, err, ErrInvalidCommand, name)
		}
	}
	long := string(bytes.Repeat([]byte("x"), 1025))
	for name, update := range map[string]DeadLetterUpdate{
		"lend name too long": {ID: 1, Lend: long}, "release name too long": {ID: 1, Release: long},
	} {
		_, err := EncodeDeadLetterUpdates([]DeadLetterUpdate{update})
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
	require.EqualValues(t, 5+4, deadLetterUpdateBytes([]DeadLetterUpdate{{Lend: "abc", Release: "de"}, {Release: "fghi"}}))
}

// A state built by hand and checked by validateDeadLetters, as a restore does.
func validatedLent(version uint8, mutate func(*pendingDeadLetter)) error {
	policy := DeadLetterPolicy{Exchange: "dlx"}
	entry := pendingDeadLetter{
		DeadLetterTransfer: DeadLetterTransfer{ID: 1, Source: "src", Policy: policy, Rejected: 5},
		Message:            messageState{ID: 1, Body: []byte("body"), DeadLetterReserve: policy.reserve("src")},
	}
	mutate(&entry)
	s := machineState{Version: version, DeadLetters: map[uint64]pendingDeadLetter{1: entry}, LastDeadLetter: 1}
	return s.validateDeadLetters()
}

func TestValidateDeadLettersLent(t *testing.T) {
	v3 := uint8(MachineVersionCrossLend)
	names := make([]string, maxQueues)
	for i := range names {
		names[i] = fmt.Sprintf("%s%04d", bytes.Repeat([]byte("n"), 1020), i)
	}
	slices.Sort(names)
	for name, tc := range map[string]struct {
		version uint8
		mutate  func(*pendingDeadLetter)
		ok      bool
	}{
		"no lend at version 2":        {2, func(e *pendingDeadLetter) { e.Remaining = []string{"a"} }, true},
		"Lent at version 2":           {2, func(e *pendingDeadLetter) { e.Lent = []string{"a"} }, false},
		"Lent at version 1":           {1, func(e *pendingDeadLetter) { e.Lent = []string{"a"} }, false},
		"Lent in Remaining":           {v3, func(e *pendingDeadLetter) { e.Remaining, e.Lent = []string{"a", "b"}, []string{"a"} }, true},
		"Lent confirmed":              {v3, func(e *pendingDeadLetter) { e.Remaining, e.Lent = []string{"b"}, []string{"a"} }, true},
		"parked":                      {v3, func(e *pendingDeadLetter) { e.Lent = []string{"a", "b"} }, true},
		"parked with copy used":       {v3, func(e *pendingDeadLetter) { e.Lent, e.Message.DeadLetterCopyUsed = []string{"a"}, true }, true},
		"copy used and nothing owed":  {v3, func(e *pendingDeadLetter) { e.Message.DeadLetterCopyUsed = true }, false},
		"unsorted Lent":               {v3, func(e *pendingDeadLetter) { e.Lent = []string{"b", "a"} }, false},
		"duplicate Lent":              {v3, func(e *pendingDeadLetter) { e.Lent = []string{"a", "a"} }, false},
		"empty name in Lent":          {v3, func(e *pendingDeadLetter) { e.Lent = []string{""} }, false},
		"plan bytes overflow by Lent": {v3, func(e *pendingDeadLetter) { e.Remaining, e.Lent = names[:maxQueues/2], names[:maxQueues/2] }, false},
		"plan bytes at the cap":       {v3, func(e *pendingDeadLetter) { e.Lent = names[:maxQueues/2] }, true},
	} {
		err := validatedLent(tc.version, tc.mutate)
		if tc.ok {
			require.NoError(t, err, name)
		} else {
			require.Error(t, err, name)
		}
	}

	var s machineState
	s.Version = v3
	s.LastDeadLetter = 3
	policy := DeadLetterPolicy{Exchange: "dlx"}
	s.DeadLetters = map[uint64]pendingDeadLetter{}
	for id, lent := range map[uint64][]string{1: {"a"}, 2: nil, 3: {"b"}} {
		entry := pendingDeadLetter{
			DeadLetterTransfer: DeadLetterTransfer{ID: id, Source: "src", Policy: policy, Rejected: 5, Lent: lent},
			Message:            messageState{ID: MessageID(id), Body: []byte("body"), DeadLetterReserve: policy.reserve("src")},
		}
		if id == 2 {
			entry.Remaining = []string{"x"}
		}
		s.DeadLetters[id] = entry
	}
	require.NoError(t, s.validateDeadLetters())
	require.Equal(t, []uint64{2}, s.deadLetterIDs)
	require.Equal(t, []uint64{1, 3}, s.parkedIDs, "restore rebuilds the parked list in order")
	require.EqualValues(t, 9+9+9, s.deadLetterPlanBytes)
}

func TestRestoreRejectsLentAtVersionTwo(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, "a")
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: "a"}))
	state, refs, _ := capture(t, f.m)
	target := &Machine{}
	require.NoError(t, target.RestoreRefs(state, refs, f.j.retain), "the genuine version 3 blob restores")
	target.ReleaseJournalSources()

	forged := forgeRefHeader(t, state, func(h *refSnapshotHeader) { h.State.Version = MachineVersionRefMove })
	before := f.j.live()
	require.Error(t, (&Machine{}).RestoreRefs(forged, refs, f.j.retain))
	require.Equal(t, before, f.j.live(), "a failed restore holds no lease")
}

type countingSource struct {
	journalSource
	reads *int
}

func (c countingSource) ReadAt(p []byte, offset int64) (int, error) {
	*c.reads++
	return c.journalSource.ReadAt(p, offset)
}

func TestCaptureBorrowedBodies(t *testing.T) {
	t.Run("found, released, unknown", func(t *testing.T) {
		f := newCustodyFix(t, MachineVersionCrossLend, 2, 40<<10, "a", "b")
		id := f.ids[0]
		require.EqualValues(t, 0b11, f.update(DeadLetterUpdate{ID: id, Lend: "a"}, DeadLetterUpdate{ID: f.ids[1], Lend: "b"}))

		got := f.borrow(BorrowedBodyItem{DeadLetter: id, Queue: "a"})
		require.Len(t, got, 1)
		require.True(t, got[0].Found)
		require.Equal(t, f.bodies[0], got[0].Body)

		got = f.borrow(BorrowedBodyItem{DeadLetter: id, Queue: "b"})
		require.False(t, got[0].Found, "a queue that did not borrow it")
		require.Empty(t, got[0].Body)
		got = f.borrow(BorrowedBodyItem{DeadLetter: 99, Queue: "a"})
		require.False(t, got[0].Found, "an unknown dead letter")

		got = f.borrow(BorrowedBodyItem{DeadLetter: id, Queue: "a"}, BorrowedBodyItem{DeadLetter: 99, Queue: "a"},
			BorrowedBodyItem{DeadLetter: f.ids[1], Queue: "b"})
		require.Len(t, got, 3, "a missing item costs no budget and does not cut the reply")
		require.True(t, got[0].Found)
		require.False(t, got[1].Found)
		require.True(t, got[2].Found)
		require.Equal(t, f.bodies[1], got[2].Body)

		require.EqualValues(t, 0b11, f.update(DeadLetterUpdate{ID: id, Completed: "a"}, DeadLetterUpdate{ID: id, Release: "a"}))
		got = f.borrow(BorrowedBodyItem{DeadLetter: id, Queue: "a"})
		require.False(t, got[0].Found, "a released body is gone")
	})

	t.Run("served prefix under the page budget", func(t *testing.T) {
		f := newCustodyFix(t, MachineVersionCrossLend, 3, 1<<20, "a")
		items := make([]BorrowedBodyItem, 3)
		for i, id := range f.ids {
			require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))
			items[i] = BorrowedBodyItem{DeadLetter: id, Queue: "a"}
		}
		got := f.borrow(items...)
		require.Len(t, got, 2, "3 x 1 MiB against a 2 MiB budget serves a prefix of 2")
		require.Equal(t, f.bodies[0], got[0].Body)
		require.Equal(t, f.bodies[1], got[1].Body)
		got = f.borrow(items[2], items[0])
		require.Len(t, got, 2)
		require.Equal(t, f.bodies[2], got[0].Body)
	})

	t.Run("an oversize first item is always served", func(t *testing.T) {
		f := newCustodyFixSizes(t, MachineVersionCrossLend, []int{DeadLetterPageBytes + 1, 40 << 10}, "a")
		for _, id := range f.ids {
			require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))
		}
		got := f.borrow(BorrowedBodyItem{DeadLetter: f.ids[0], Queue: "a"}, BorrowedBodyItem{DeadLetter: f.ids[1], Queue: "a"})
		require.Len(t, got, 1, "the next item would pass the budget")
		require.Equal(t, f.bodies[0], got[0].Body)
		got = f.borrow(BorrowedBodyItem{DeadLetter: f.ids[1], Queue: "a"})
		require.Equal(t, f.bodies[1], got[0].Body)
	})

	t.Run("a spliced source returns the spliced bytes", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{})
		f.declare(spliceDLQ, true)
		record := rawRecord(48<<10, 7)
		f.publish(record)
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ)
		prefix := validPrefix(record, 300, 3)
		f.move(id, spliceDLQ, 64, prefix)
		require.NotZero(t, f.ready(spliceDLQ)[0].Spliced)
		second := f.reject(spliceDLQ, 1)[0]
		f.m.state.Version = MachineVersionCrossLend
		f.plan(second, "remote")
		data, err := EncodeDeadLetterUpdates([]DeadLetterUpdate{{ID: second, Lend: "remote"}})
		require.NoError(t, err)
		require.EqualValues(t, 1, mustDecode(t, f.m.Apply(data)).DeadLetterApplied)

		want := concat(prefix, record.stored()[64:])
		require.Equal(t, want, f.pending(second))
		got := captureBorrowed(t, f.m, BorrowedBodyItem{DeadLetter: second, Queue: "remote"})
		require.True(t, got[0].Found)
		require.Equal(t, want, got[0].Body)
	})

	t.Run("bodies are read off the machine, after capture", func(t *testing.T) {
		m := &Machine{}
		toVersion(t, m, MachineVersionCrossLend)
		j := &fakeJournal{}
		reads := 0
		wrap := func(s journalSource) io.ReaderAt { return countingSource{journalSource: s, reads: &reads} }
		body := filled(64<<10, 9)
		ids := rejectBodies(t, m, j, "src", [][]byte{body}, wrap)
		f := &custodyFix{t: t, m: m, j: j, ids: ids, bodies: [][]byte{body}}
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: ids[0], Plan: []string{"a"}}))
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: ids[0], Lend: "a"}))

		request, err := EncodeBorrowedBodyRequest([]BorrowedBodyItem{{DeadLetter: ids[0], Queue: "a"}})
		require.NoError(t, err)
		reads = 0
		encode, size, err := m.CaptureBorrowedBodies(request)
		require.NoError(t, err)
		require.Zero(t, reads, "capture under the group lock touches no journal bytes")
		require.Equal(t, len(body), size)

		// The shard moves on before the encoder runs, as it does off-lock.
		require.EqualValues(t, 0b11, f.update(DeadLetterUpdate{ID: ids[0], Completed: "a"}, DeadLetterUpdate{ID: ids[0], Release: "a"}))
		frame, err := encode()
		require.NoError(t, err)
		require.NotZero(t, reads, "the encoder reads the cold body")
		got, err := DecodeBorrowedBodies(frame, 1)
		require.NoError(t, err)
		require.True(t, got[0].Found)
		require.Equal(t, body, got[0].Body, "the capture is independent of later applies")
	})

	t.Run("requests", func(t *testing.T) {
		item := BorrowedBodyItem{DeadLetter: 1, Queue: "a"}
		many := make([]BorrowedBodyItem, MaxBorrowedBodyItems)
		for i := range many {
			many[i] = item
		}
		request, err := EncodeBorrowedBodyRequest(many)
		require.NoError(t, err, "32 items is the limit")
		require.True(t, IsBorrowedBodyRequest(request))
		_, err = EncodeBorrowedBodyRequest(append(many, item))
		require.ErrorIs(t, err, ErrInvalidCommand)
		for name, items := range map[string][]BorrowedBodyItem{
			"none": nil, "no id": {{Queue: "a"}}, "no queue": {{DeadLetter: 1}}, "long queue": {{DeadLetter: 1, Queue: string(make([]byte, 1025))}},
		} {
			_, err := EncodeBorrowedBodyRequest(items)
			require.ErrorIs(t, err, ErrInvalidCommand, name)
		}
		escaped := make([]BorrowedBodyItem, MaxBorrowedBodyItems)
		for i := range escaped {
			escaped[i] = BorrowedBodyItem{DeadLetter: 1, Queue: string(bytes.Repeat([]byte{1}, 1024))}
		}
		_, err = EncodeBorrowedBodyRequest(escaped)
		require.ErrorIs(t, err, ErrInvalidCommand, "JSON escapes can push a valid request past the size cap")
		require.False(t, IsBorrowedBodyRequest(nil))
		require.False(t, IsBorrowedBodyRequest([]byte{assignmentRequestTag, 0}))
		require.False(t, IsBorrowedBodyRequest([]byte{assignmentReplicaTag}))
		require.EqualValues(t, 0xa9, request[0])

		m := &Machine{}
		for name, data := range map[string][]byte{
			"empty": nil, "wrong tag": {assignmentRequestTag}, "tag only": {borrowedBodyRequestTag},
			"garbage": append([]byte{borrowedBodyRequestTag}, "not a frame"...), "truncated": request[:len(request)-2],
			"too large": append([]byte{borrowedBodyRequestTag}, make([]byte, maxBorrowedBodyRequestBytes)...),
		} {
			_, _, err := m.CaptureBorrowedBodies(data)
			require.ErrorIs(t, err, ErrInvalidCommand, name)
		}
		forged, err := encodeFrame([]BorrowedBodyItem{{DeadLetter: 0, Queue: "a"}}, nil)
		require.NoError(t, err)
		_, _, err = m.CaptureBorrowedBodies(append([]byte{borrowedBodyRequestTag}, forged...))
		require.ErrorIs(t, err, ErrInvalidCommand, "a forged request is validated like an encoded one")
		trailing, err := encodeFrame([]BorrowedBodyItem{{DeadLetter: 1, Queue: "a"}}, []byte("x"))
		require.NoError(t, err)
		_, _, err = m.CaptureBorrowedBodies(append([]byte{borrowedBodyRequestTag}, trailing...))
		require.ErrorIs(t, err, ErrInvalidCommand, "a request carries no body")
	})
}

func TestDecodeBorrowedBodiesRejectsMalformedReplies(t *testing.T) {
	good := func(records []borrowedBodyRecord, body string) []byte {
		frame, err := encodeFrame(records, []byte(body))
		require.NoError(t, err)
		return frame
	}
	found := borrowedBodyRecord{Found: true, Size: 3}
	got, err := DecodeBorrowedBodies(good([]borrowedBodyRecord{found, {}, {Found: true, Size: 2}}, "abcde"), 3)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.True(t, got[0].Found)
	require.Equal(t, "abc", string(got[0].Body))
	require.False(t, got[1].Found)
	require.Equal(t, "de", string(got[2].Body))
	got, err = DecodeBorrowedBodies(good([]borrowedBodyRecord{found}, "abc"), 3)
	require.NoError(t, err)
	require.Len(t, got, 1, "a served prefix shorter than the request is valid")

	for name, frame := range map[string][]byte{
		"empty prefix":         good(nil, ""),
		"longer than request":  good([]borrowedBodyRecord{{}, {}, {}, {}}, ""),
		"body shorter":         good([]borrowedBodyRecord{found}, "ab"),
		"trailing body":        good([]borrowedBodyRecord{found}, "abcd"),
		"missing with a size":  good([]borrowedBodyRecord{{Size: 3}}, "abc"),
		"negative size":        good([]borrowedBodyRecord{{Found: true, Size: -1}, {Found: true, Size: 4}}, "abc"),
		"size over the limit":  good([]borrowedBodyRecord{{Found: true, Size: maxMessageBytes + 1}}, "abc"),
		"not a frame":          []byte("junk"),
		"nil":                  nil,
		"header is not a list": mustFrame(t, struct{ Found bool }{true}),
	} {
		_, err := DecodeBorrowedBodies(frame, 3)
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
	_, err = DecodeBorrowedBodies(good([]borrowedBodyRecord{found}, "abc"), 0)
	require.ErrorIs(t, err, ErrInvalidCommand, "a request has at least one item")
}

func TestParkedListsSurviveManyTransitions(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 6, 40<<10, "a")
	for _, id := range f.ids {
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))
	}
	// Park out of order, then free some out of order.
	for _, i := range []int{4, 1, 5, 0} {
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[i], Completed: "a"}))
	}
	require.Equal(t, []uint64{f.ids[0], f.ids[1], f.ids[4], f.ids[5]}, f.m.state.parkedIDs, "parkedIDs stays sorted")
	require.Equal(t, []uint64{f.ids[2], f.ids[3]}, f.m.state.deadLetterIDs)
	require.True(t, f.m.HasDeadLetters())
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[1], Release: "a"}))
	require.Equal(t, []uint64{f.ids[0], f.ids[4], f.ids[5]}, f.m.state.parkedIDs)
	f.requireRestoreRebuilds()
	for _, i := range []int{2, 3} {
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[i], Completed: "a"}))
	}
	require.False(t, f.m.HasDeadLetters())
	for _, i := range []int{0, 2, 3, 4, 5} {
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[i], Release: "a"}))
	}
	f.requireNoLeak()
}

func TestParkedEntriesDoNotCostAPageSweep(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 40, 40<<10, "a")
	for _, id := range f.ids {
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Completed: "a"}))
	}
	require.False(t, f.m.HasDeadLetters())
	require.Empty(t, f.m.state.deadLetterIDs, "the sweep list holds no parked entry")
	require.Len(t, f.m.state.parkedIDs, 40)
	encode, wire, logical := f.m.CaptureDeadLetterPage(0, 0)
	require.Zero(t, wire+logical)
	frame, err := encode()
	require.NoError(t, err)
	page, err := DecodeDeadLetterPage(frame)
	require.NoError(t, err)
	require.Empty(t, page.Entries)
}

func TestCompactDeadLetterIDsCountsParkedSeparately(t *testing.T) {
	policy := DeadLetterPolicy{Exchange: "dlx"}
	build := func(parked int) machineState {
		s := machineState{DeadLetters: map[uint64]pendingDeadLetter{}}
		for id := uint64(1); id <= 3000; id++ {
			if id > 2900 {
				s.DeadLetters[id] = pendingDeadLetter{DeadLetterTransfer: DeadLetterTransfer{ID: id, Source: "src", Policy: policy}}
			}
			if id <= 2900+uint64(100-parked) {
				s.deadLetterIDs = append(s.deadLetterIDs, id)
			} else {
				s.parkedIDs = append(s.parkedIDs, id)
			}
		}
		return s
	}
	s := build(50)
	s.compactDeadLetterIDs()
	require.Len(t, s.deadLetterIDs, 50, "stale ids go, parked ids were never in the list")
	require.EqualValues(t, 2901, s.deadLetterIDs[0])
	require.Len(t, s.parkedIDs, 50)

	small := machineState{DeadLetters: map[uint64]pendingDeadLetter{1: {}, 2: {}}, deadLetterIDs: []uint64{1, 2, 3}, parkedIDs: []uint64{2}}
	small.compactDeadLetterIDs()
	require.Equal(t, []uint64{1, 2, 3}, small.deadLetterIDs, "a short list is left alone")

	empty := machineState{DeadLetters: map[uint64]pendingDeadLetter{}, deadLetterIDs: []uint64{1}, parkedIDs: []uint64{2}}
	empty.compactDeadLetterIDs()
	require.Nil(t, empty.DeadLetters)
	require.Nil(t, empty.deadLetterIDs)
	require.Nil(t, empty.parkedIDs)
}
