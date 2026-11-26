package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

const (
	coldQueue   = "/a-cold"
	borrowQueue = "/b-borrow"
)

// borrowedRecord is the page record of a borrowed message: an inline body.
func borrowedRecord(idDelta int64, flags byte, body []byte) []byte {
	rec := binary.AppendVarint(nil, idDelta)
	rec = append(rec, flags)
	rec = binary.AppendUvarint(rec, uint64(len(body)))
	return append(rec, body...)
}

const borrowedFlags = recInline | recBorrowed

// borrowSnapshotBase holds one cold message in a queue that sorts first and two
// borrowed messages after it, so a forged tail meets a held lease.
type borrowSnapshotBase struct {
	m         *Machine
	j         *fakeJournal
	state     []byte
	refs      []clusterproposal.BodyRef
	envs      [][]byte
	coldRec   []byte
	borrowRec [][]byte
}

func newBorrowSnapshotBase(t *testing.T) *borrowSnapshotBase {
	t.Helper()
	f := newBorrowFix(t)
	j := &fakeJournal{}
	f.declare(coldQueue, false)
	f.declare(borrowQueue, false)
	wire, err := EncodePublishCommand(coldQueue, f.inc[coldQueue], PublishRecord{Body: pattern(300, 1)})
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, applyWire(t, f.m, wire, j.source(wire))).Err())
	b := &borrowSnapshotBase{m: f.m, j: j}
	b.envs = [][]byte{f.env(borrowQueue, 1), f.env(borrowQueue, 2)}
	require.EqualValues(t, 3, f.borrow(borrowQueue, b.envs...).DeadLetterApplied)
	b.state, b.refs, _ = capture(t, f.m)
	require.Len(t, b.refs, 1)

	// The cold queue sorts first, its message has ID 1, and so does the first
	// borrowed one: ID deltas are 0 and then 1.
	b.borrowRec = [][]byte{borrowedRecord(0, borrowedFlags, b.envs[0]), borrowedRecord(1, borrowedFlags, b.envs[1])}
	_, pages := splitPages(t, b.state)
	require.Len(t, pages, 1)
	page := b.state[pages[0].start+refPageHeader : pages[0].start+refPageHeader+pages[0].length]
	tail := bytes.Join(b.borrowRec, nil)
	require.True(t, bytes.HasSuffix(page, tail), "a borrowed message is an inline record with flags recInline|recBorrowed")
	b.coldRec = page[:len(page)-len(tail)]
	return b
}

// restore applies blob to a fresh machine that already holds a message, and
// checks that a failure holds no lease and changes nothing.
func (b *borrowSnapshotBase) restore(t *testing.T, blob []byte, refs []clusterproposal.BodyRef) error {
	t.Helper()
	target := newBorrowFix(t)
	target.declare(coldQueue, false)
	target.borrow(coldQueue, target.env(coldQueue, 77))
	before, _, _ := capture(t, target.m)
	jj := &fakeJournal{data: b.j.data}
	err := target.m.RestoreRefs(blob, refs, jj.retain)
	if err != nil {
		require.Zero(t, jj.live(), "a failed restore holds no lease")
		after, _, _ := capture(t, target.m)
		require.Equal(t, before, after, "a failed restore leaves the machine unchanged")
		requireBorrowState(t, target.m)
	}
	return err
}

func TestRefSnapshotBorrowedRoundTrip(t *testing.T) {
	f := newBorrowFix(t)
	j := &fakeJournal{}
	const staged, gen2 = "/staged", "/gen2"
	f.declare(coldQueue, false)
	f.declare(borrowQueue, false)
	f.declare(staged, true)
	f.declare(gen2, false)
	wire, err := EncodePublishCommand(coldQueue, f.inc[coldQueue], PublishRecord{Body: pattern(300, 1)})
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, applyWire(t, f.m, wire, j.source(wire))).Err())
	plain, err := EncodeCommand(QueueCommand{Kind: PublishMessage, Queue: coldQueue, Body: []byte("heap")})
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, f.m.Apply(plain)).Err())

	// Ready, in flight, staged for a second generation, and an outbox with a gap.
	var spent, stage [][]byte
	for id := uint64(1); id <= 3; id++ {
		spent = append(spent, f.env(borrowQueue, id))
	}
	inFlight, readyA, readyB := f.env(borrowQueue, 4), f.env(borrowQueue, 5), f.env(borrowQueue, 6)
	live := append(append([][]byte{}, spent...), inFlight, readyA, readyB)
	require.EqualValues(t, 1<<len(live)-1, f.borrow(borrowQueue, live...).DeadLetterApplied)
	for range spent {
		f.settle(borrowQueue, AckMessage, f.claim(borrowQueue))
	}
	f.claim(borrowQueue)
	stage = [][]byte{f.env(staged, 20), f.env(staged, 21)}
	require.EqualValues(t, 0b11, f.borrow(staged, stage...).DeadLetterApplied)
	for range stage {
		f.settle(staged, DropMessage, f.claim(staged))
	}
	require.Len(t, f.m.state.DeadLetters, 2)
	require.NoError(t, f.clear(releaseOf(spent[1])).Err())
	require.Equal(t, []BorrowRelease{releaseOf(spent[0]), releaseOf(spent[2])}, outbox(f.m))
	require.Len(t, f.m.state.BorrowReleases, 3, "one cleared slot sits between the live entries")
	require.Equal(t, 1, f.m.state.releaseRemoved)
	require.Len(t, f.m.state.Queues[borrowQueue].Sessions[1].Flights, 1)
	requireBorrowState(t, f.m)

	state, refs, legacy := capture(t, f.m)
	require.False(t, legacy)
	require.Len(t, refs, 1)
	restored := &Machine{}
	jj := &fakeJournal{data: j.data}
	require.NoError(t, restored.RestoreRefs(state, refs, jj.retain))
	again, againRefs, _ := capture(t, restored)
	require.Equal(t, state, again, "the v3 snapshot round-trips byte for byte")
	require.Equal(t, refs, againRefs)
	requireBorrowState(t, restored)
	require.Equal(t, outbox(f.m), restored.state.BorrowReleases, "only live outbox entries travel")
	require.Zero(t, restored.state.releaseRemoved)
	for name, got := range map[string]uint64{"bodies": restored.state.bodies, "messages": restored.state.messages,
		"unrefBytes": restored.state.unrefBytes, "borrowedBytes": restored.state.borrowedBytes} {
		want := map[string]uint64{"bodies": f.m.state.bodies, "messages": f.m.state.messages,
			"unrefBytes": f.m.state.unrefBytes, "borrowedBytes": f.m.state.borrowedBytes}[name]
		require.Equal(t, want, got, name)
	}
	require.Equal(t, f.m.state.borrows, restored.state.borrows)
	require.Equal(t, deliveredAll(t, f.m), deliveredAll(t, restored))
	var borrowedLive int
	for _, q := range restored.state.Queues {
		for _, message := range q.Ready {
			if message.Borrowed {
				borrowedLive++
				require.Nil(t, message.cold)
				require.False(t, message.inline)
				require.Zero(t, message.LogicalSize)
			}
		}
	}
	require.Equal(t, 2, borrowedLive)
	for id := uint64(1); id <= 2; id++ {
		require.True(t, restored.state.DeadLetters[id].Message.Borrowed, "a staged dead letter keeps its flag")
	}

	t.Run("the restored machine keeps working", func(t *testing.T) {
		g := &borrowFix{t: t, m: restored, inc: f.inc, sess: f.sess}
		g.settle(borrowQueue, AckMessage, g.claim(borrowQueue))
		before := len(outbox(restored))
		require.NoError(t, g.clear(outbox(restored)[0]).Err())
		require.Len(t, outbox(restored), before-1)
		requireBorrowState(t, restored)
		// A restored live key still dedupes, and a restored outbox key too.
		retry := g.borrow(borrowQueue, readyB)
		require.EqualValues(t, 1, retry.DeadLetterApplied)
		for _, r := range outbox(restored) {
			_, waiting := restored.state.releaseIndex[r.key()]
			require.True(t, waiting)
		}
		requireBorrowState(t, restored)
	})

	t.Run("restoring over a machine that has its own borrowed state replaces it", func(t *testing.T) {
		other := newBorrowFix(t)
		other.declare(borrowQueue, false)
		other.borrow(borrowQueue, other.env(borrowQueue, 500))
		other.settle(borrowQueue, AckMessage, other.claim(borrowQueue))
		other.borrow(borrowQueue, other.env(borrowQueue, 501))
		require.NoError(t, other.m.RestoreRefs(state, refs, (&fakeJournal{data: j.data}).retain))
		requireBorrowState(t, other.m)
		again, _, _ := capture(t, other.m)
		require.Equal(t, state, again)
		other.m.ReleaseJournalSources()
	})
}

func TestRefSnapshotWithoutBorrowedStateAddsNothing(t *testing.T) {
	f := newBorrowFix(t)
	f.declare(borrowDLQ, false)
	state, _, _ := capture(t, f.m)
	header, _ := splitPages(t, state)
	require.NotContains(t, string(header), "BorrowReleases", "the outbox is omitted when empty")
	require.NotContains(t, string(header), "Borrowed")
}

func TestRefSnapshotRejectsBadBorrowed(t *testing.T) {
	b := newBorrowSnapshotBase(t)
	good := forgePages(b.state, append([][]byte{b.coldRec}, b.borrowRec...)...)
	require.NoError(t, b.restore(t, good, b.refs), "the hand-built records are valid")

	env := func(queue string, id uint64) []byte { return borrowedEnvelope(t, queue, id, 200, 40) }
	tail := func(records ...[]byte) []byte { return forgePages(b.state, append([][]byte{b.coldRec}, records...)...) }
	header := func(mutate func(*refSnapshotHeader)) []byte { return forgeRefHeader(t, good, mutate) }
	bad := bytes.Clone(b.envs[0])
	bad[len(bad)-1] = 0
	truncated := b.envs[0][:len(b.envs[0])-3]
	outboxFor := func(envs ...[]byte) []BorrowRelease {
		var out []BorrowRelease
		for _, e := range envs {
			out = append(out, releaseOf(e))
		}
		return out
	}
	withLogical := append(binary.AppendVarint(nil, 0), borrowedFlags|recLogical)
	withLogical = binary.AppendUvarint(withLogical, 1<<20)
	withLogical = binary.AppendUvarint(withLogical, uint64(len(b.envs[0])))
	withLogical = append(withLogical, b.envs[0]...)

	for name, tc := range map[string]struct {
		blob []byte
		want error
	}{
		"flag under header version 2": {header(func(h *refSnapshotHeader) { h.State.Version = MachineVersionRefMove }), errInvalidRefSnapshot},
		"flag under header version 1": {header(func(h *refSnapshotHeader) { h.State.Version = MachineVersionIndexed }), errInvalidRefSnapshot},
		"unknown flag 1<<6":           {tail(borrowedRecord(0, borrowedFlags|1<<6, b.envs[0]), b.borrowRec[1]), errInvalidRefSnapshot},
		"not inline":                  {tail(borrowedRecord(0, recBorrowed, b.envs[0]), b.borrowRec[1]), nil},
		"with a logical size":         {tail(withLogical, b.borrowRec[1]), nil},
		"with a spliced size":         {tail(splicedInline(0, borrowedFlags|recSpliced, 21, b.envs[0]), b.borrowRec[1]), errInvalidRefSnapshot},
		"garbage envelope":            {tail(borrowedRecord(0, borrowedFlags, []byte("not an envelope at all")), b.borrowRec[1]), nil},
		"empty envelope":              {tail(borrowedRecord(0, borrowedFlags, nil), b.borrowRec[1]), nil},
		"bad trailer":                 {tail(borrowedRecord(0, borrowedFlags, bad), b.borrowRec[1]), nil},
		"truncated trailer":           {tail(borrowedRecord(0, borrowedFlags, truncated), b.borrowRec[1]), nil},
		"another queue's envelope":    {tail(borrowedRecord(0, borrowedFlags, env(coldQueue, 1)), b.borrowRec[1]), nil},
		"duplicate key":               {tail(b.borrowRec[0], borrowedRecord(1, borrowedFlags, b.envs[0])), nil},
		"live and in the outbox": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = outboxFor(b.envs[1])
		}), nil},
		"outbox under version 2": {header(func(h *refSnapshotHeader) {
			h.State.Version = MachineVersionRefMove
			h.State.BorrowReleases = outboxFor(env(borrowQueue, 9))
		}), errInvalidRefSnapshot},
		"outbox duplicate": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = outboxFor(env(borrowQueue, 9), env(borrowQueue, 9))
		}), nil},
		"outbox zero custodian": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = []BorrowRelease{{DeadLetter: 1, Queue: borrowQueue, Bytes: 5}}
		}), nil},
		"outbox zero dead letter": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = []BorrowRelease{{Custodian: 1, Queue: borrowQueue, Bytes: 5}}
		}), nil},
		"outbox bad name": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = []BorrowRelease{{Custodian: 1, DeadLetter: 1, Queue: "", Bytes: 5}}
		}), nil},
		"outbox name over 255": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = []BorrowRelease{{Custodian: 1, DeadLetter: 1, Queue: string(bytes.Repeat([]byte{'q'}, 256)), Bytes: 5}}
		}), nil},
		"outbox zero bytes": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = []BorrowRelease{{Custodian: 1, DeadLetter: 1, Queue: borrowQueue}}
		}), nil},
		"outbox bytes over the message cap": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = []BorrowRelease{{Custodian: 1, DeadLetter: 1, Queue: borrowQueue, Bytes: maxMessageBytes + 1}}
		}), nil},
		"cap: outbox alone": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = []BorrowRelease{{Custodian: 1, DeadLetter: 1, Queue: borrowQueue, Bytes: maxSplicedBytes + 1}}
		}), ErrCapacity},
		"cap: outbox plus live": {header(func(h *refSnapshotHeader) {
			h.State.BorrowReleases = []BorrowRelease{{Custodian: 1, DeadLetter: 1, Queue: borrowQueue, Bytes: maxSplicedBytes - 10}}
		}), ErrCapacity},
		"borrowed message in the header": {header(func(h *refSnapshotHeader) {
			h.State.DeadLetters = map[uint64]pendingDeadLetter{1: {
				DeadLetterTransfer: DeadLetterTransfer{ID: 1, Source: borrowQueue, Policy: DeadLetterPolicy{Exchange: "dlx"}, Rejected: 1},
				Message:            messageState{Borrowed: true},
			}}
			h.State.LastDeadLetter, h.DeadLetters = 1, 1
		}), errInvalidRefSnapshot},
	} {
		t.Run(name, func(t *testing.T) {
			err := b.restore(t, tc.blob, b.refs)
			require.Error(t, err)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			}
		})
	}
}

// A pending dead letter holds its borrowed message under the source's name.
func TestRefSnapshotBorrowedPendingEntry(t *testing.T) {
	f := newBorrowFix(t)
	f.declare(borrowDLQ, true)
	env := f.env(borrowDLQ, 1)
	require.EqualValues(t, 1, f.borrow(borrowDLQ, env).DeadLetterApplied)
	f.settle(borrowDLQ, DropMessage, f.claim(borrowDLQ))
	state, refs, _ := capture(t, f.m)
	restore := func(blob []byte) error {
		return (&Machine{}).RestoreRefs(blob, refs, nil)
	}
	require.NoError(t, restore(state))
	require.Error(t, restore(forgeRefHeader(t, state, func(h *refSnapshotHeader) {
		entry := h.State.DeadLetters[1]
		entry.Source = "/some-other-queue"
		h.State.DeadLetters[1] = entry
	})), "the envelope names the DLQ, so a different source is a forgery")
	require.Error(t, restore(forgeRefHeader(t, state, func(h *refSnapshotHeader) {
		entry := h.State.DeadLetters[1]
		entry.Lent = []string{"remote"}
		h.State.DeadLetters[1] = entry
	})), "a borrowed message is never lent on")
	require.Error(t, restore(forgeRefHeader(t, state, func(h *refSnapshotHeader) {
		h.State.BorrowReleases = []BorrowRelease{releaseOf(env)}
	})), "live in the dead letter and in the outbox")
	require.Error(t, restore(forgeRefHeader(t, state, func(h *refSnapshotHeader) {
		entry := h.State.DeadLetters[1]
		entry.Message = messageState{Borrowed: true}
		h.State.DeadLetters[1] = entry
	})), "the header carries no messages, so a flag there is a second encoding")
}

// An outbox needs version 3 even when nothing else in the blob is borrowed.
func TestRefSnapshotOutboxNeedsVersionThree(t *testing.T) {
	f := newBorrowFix(t)
	f.declare(borrowDLQ, false)
	state, refs, _ := capture(t, f.m)
	entry := []BorrowRelease{releaseOf(f.env(borrowDLQ, 1))}
	withOutbox := forgeRefHeader(t, state, func(h *refSnapshotHeader) { h.State.BorrowReleases = entry })
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(withOutbox, refs, nil), "version 3 accepts an outbox of its own")
	require.Equal(t, entry, restored.state.BorrowReleases)
	for _, version := range []uint8{MachineVersionIndexed, MachineVersionRefMove} {
		blob := forgeRefHeader(t, state, func(h *refSnapshotHeader) {
			h.State.Version = version
			h.State.BorrowReleases = entry
		})
		require.ErrorIs(t, (&Machine{}).RestoreRefs(blob, refs, nil), errInvalidBorrowSnapshot, "version %d", version)
	}
}

// Version 0 state cannot carry a borrowed message, however it is forged.
func TestRestoreRejectsBorrowedAtVersionZero(t *testing.T) {
	m := &Machine{}
	require.NoError(t, apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName}).Err())
	require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("body")}).Err())
	require.NoError(t, (&Machine{}).Restore(mustSnapshot(t, m)))
	m.state.Queues[queueName].Ready[0].Borrowed = true
	require.Error(t, (&Machine{}).Restore(mustSnapshot(t, m)))
}
