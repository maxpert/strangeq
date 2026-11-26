package clusterqueue

import (
	"encoding/binary"
	"hash/crc32"
	"testing"
	"unsafe"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/stretchr/testify/require"
)

const (
	borrowDLQ       = "/borrow-dlq"
	borrowCustodian = 7
)

// borrowedStored is a raw stored envelope as the custodian holds it, and the
// length of its header.
func borrowedStored(id uint64, payload int) ([]byte, int) {
	header := refHeader(clusterpayload.RawEnvelope, "orig-ex", "orig.key", pattern(24, id), uint64(payload))
	return concat(header, pattern(payload, id)), len(header)
}

// borrowedEnvelope is the kind 4 envelope for dead letter id of the custodian.
// A larger props pads the replicated record without changing the body.
func borrowedEnvelope(t testing.TB, queue string, id uint64, payload, props int) []byte {
	t.Helper()
	stored, skip := borrowedStored(id, payload)
	header := refHeader(clusterpayload.RawEnvelope, "dlx", "dead", pattern(props, id), uint64(payload))
	env, err := clusterpayload.AppendBorrowedEnvelope(nil, header, clusterpayload.BorrowRef{
		Custodian: borrowCustodian, DeadLetter: id, Skip: uint32(skip), StoredSize: uint32(len(stored)),
		StoredCRC: crc32.Checksum(stored[skip:], journalBodyChecksum), StoredKind: clusterpayload.RawEnvelope, Queue: queue,
	}, maxMessageBytes)
	require.NoError(t, err)
	return env
}

func keyOf(t testing.TB, env []byte) borrowKey {
	t.Helper()
	_, ref, err := clusterpayload.ParseBorrowedEnvelope(env, maxMessageBytes)
	require.NoError(t, err)
	return borrowKey{ref.Custodian, ref.DeadLetter, ref.Queue}
}

// releaseOf is the outbox entry that removing a message holding env produces.
func releaseOf(env []byte) BorrowRelease {
	_, ref, err := clusterpayload.ParseBorrowedEnvelope(env, maxMessageBytes)
	if err != nil {
		panic(err)
	}
	return BorrowRelease{Custodian: ref.Custodian, DeadLetter: ref.DeadLetter, Queue: ref.Queue, Bytes: uint32(len(env))}
}

// borrowFix is a borrower shard at machine version 3.
type borrowFix struct {
	t    *testing.T
	m    *Machine
	inc  map[string]QueueID
	sess map[string]QueueCommand
}

func newBorrowFix(t *testing.T) *borrowFix {
	t.Helper()
	f := &borrowFix{t: t, m: &Machine{}, inc: map[string]QueueID{}, sess: map[string]QueueCommand{}}
	toVersion(t, f.m, MachineVersionCrossLend)
	return f
}

// declare creates a durable queue with a pull session 1.
func (f *borrowFix) declare(name string, deadLetter bool) {
	f.t.Helper()
	spec := QueueSpec{Durable: true}
	if deadLetter {
		spec.DeadLetter = &DeadLetterPolicy{Exchange: "dlx-" + name}
	}
	declared := apply(f.t, f.m, QueueCommand{Kind: DeclareQueue, Queue: name, QueueSpec: spec})
	require.NoError(f.t, declared.Err())
	f.inc[name] = declared.Queue.Incarnation
	session := QueueCommand{Queue: name, Incarnation: declared.Queue.Incarnation, Session: 1, Owner: "puller"}
	open := session
	open.Kind, open.Prefetch, open.Deadline = OpenQueueSession, 64, deadLetterTestTime
	require.NoError(f.t, apply(f.t, f.m, open).Err())
	f.sess[name] = session
}

func (f *borrowFix) env(queue string, id uint64) []byte {
	return borrowedEnvelope(f.t, queue, id, 200, 40)
}

// borrow applies one kind 26 command with the queue's current incarnation.
func (f *borrowFix) borrow(queue string, envs ...[]byte) QueueResponse {
	f.t.Helper()
	wire, err := EncodeBorrowedDeadLetters(queue, f.inc[queue], envs)
	require.NoError(f.t, err)
	return mustDecode(f.t, f.m.Apply(wire))
}

func (f *borrowFix) op(queue string, kind QueueCommandKind, mutate func(*QueueCommand)) QueueResponse {
	f.t.Helper()
	c := f.sess[queue]
	c.Kind, c.Sequence, c.Attempt, c.RejectedAt = kind, c.Sequence+1, 0, 0
	if mutate != nil {
		mutate(&c)
	}
	reply := apply(f.t, f.m, c)
	f.sess[queue] = c
	return reply
}

func (f *borrowFix) claim(queue string) AttemptID {
	f.t.Helper()
	reply := f.op(queue, ClaimMessage, nil)
	require.NoError(f.t, reply.Err())
	return reply.Result.Delivery.Attempt
}

func (f *borrowFix) settle(queue string, kind QueueCommandKind, attempt AttemptID) {
	f.t.Helper()
	require.NoError(f.t, f.op(queue, kind, func(c *QueueCommand) {
		c.Attempt = attempt
		if kind == DropMessage && f.m.state.Queues[queue].Spec.DeadLetter != nil {
			c.RejectedAt = deadLetterTestTime
		}
	}).Err())
}

func (f *borrowFix) clearWire(releases ...BorrowRelease) []byte {
	f.t.Helper()
	wire, err := EncodeClearBorrowReleases(releases)
	require.NoError(f.t, err)
	return wire
}

func (f *borrowFix) clear(releases ...BorrowRelease) QueueResponse {
	f.t.Helper()
	return mustDecode(f.t, f.m.Apply(f.clearWire(releases...)))
}

// clearAll clears any number of releases, a command at a time.
func (f *borrowFix) clearAll(releases ...BorrowRelease) {
	f.t.Helper()
	for len(releases) != 0 {
		n := min(len(releases), MaxClearBorrowReleases)
		require.NoError(f.t, f.clear(releases[:n]...).Err())
		releases = releases[n:]
	}
}

// outbox is the live part of the outbox, in order.
func outbox(m *Machine) []BorrowRelease {
	var live []BorrowRelease
	for _, r := range m.state.BorrowReleases {
		if r.Custodian != 0 {
			live = append(live, r)
		}
	}
	return live
}

// requireBorrowState recomputes every derived borrower field from the
// replicated state and requires the incremental copy to match.
func requireBorrowState(t *testing.T, m *Machine) {
	t.Helper()
	s := &m.state
	live := map[borrowKey]struct{}{}
	var bytes uint64
	visit := func(message messageState) {
		if !message.Borrowed {
			return
		}
		key := keyOf(t, message.Body)
		_, dup := live[key]
		require.False(t, dup, "two live borrowed messages share %v", key)
		live[key] = struct{}{}
		bytes += uint64(len(message.Body))
	}
	for _, q := range s.Queues {
		for _, message := range q.Ready {
			visit(message)
		}
		for _, sess := range q.Sessions {
			for _, message := range sess.Flights {
				visit(message)
			}
		}
	}
	for _, entry := range s.DeadLetters {
		visit(entry.Message)
	}
	require.Equal(t, len(live), len(s.borrows))
	for key := range live {
		require.Contains(t, s.borrows, key)
	}
	index := map[borrowKey]int{}
	removed := 0
	for i, r := range s.BorrowReleases {
		if r.Custodian == 0 {
			removed++
			require.Zero(t, r, "a removed entry is cleared")
			continue
		}
		key := borrowKey{r.Custodian, r.DeadLetter, r.Queue}
		_, dup := index[key]
		require.False(t, dup)
		_, alsoLive := live[key]
		require.False(t, alsoLive, "a key is live or in the outbox, never both")
		index[key] = i
		bytes += uint64(r.Bytes)
	}
	require.Equal(t, index, nonNilIndex(s.releaseIndex))
	require.Equal(t, removed, s.releaseRemoved)
	require.Equal(t, bytes, s.borrowedBytes)
	require.Equal(t, len(index) != 0, m.HasBorrowReleases())
}

func nonNilIndex(m map[borrowKey]int) map[borrowKey]int {
	if m == nil {
		return map[borrowKey]int{}
	}
	return m
}

func TestBorrowedCommandKinds(t *testing.T) {
	require.EqualValues(t, 26, PublishBorrowedDeadLetters)
	require.EqualValues(t, 27, ClearBorrowReleases)
	require.EqualValues(t, 32<<10, MaxBorrowedBatchBytes)
}

func TestMessageStateSizeUnchangedByBorrowed(t *testing.T) {
	require.EqualValues(t, 64, unsafe.Sizeof(messageState{}))
}

func TestBorrowedPublishDedupesByKey(t *testing.T) {
	f := newBorrowFix(t)
	f.declare(borrowDLQ, false)
	env := f.env(borrowDLQ, 1)
	q := f.m.state.Queues[borrowDLQ]

	first := f.borrow(borrowDLQ, env)
	require.NoError(t, first.Err())
	require.EqualValues(t, 1, first.Count)
	require.EqualValues(t, 1, first.DeadLetterApplied)
	require.Len(t, q.Ready, 1)
	require.True(t, q.Ready[0].Borrowed)
	require.Equal(t, env, q.Ready[0].Body)
	require.EqualValues(t, len(env), f.m.state.borrowedBytes)
	requireBorrowState(t, f.m)

	retry := f.borrow(borrowDLQ, env)
	require.NoError(t, retry.Err())
	require.EqualValues(t, 1, retry.Count, "a retry of a live key is accepted so the sender can complete it")
	require.EqualValues(t, 1, retry.DeadLetterApplied)
	require.Len(t, q.Ready, 1, "a live key makes no second message")
	require.EqualValues(t, 1, q.LastMessage)

	f.settle(borrowDLQ, AckMessage, f.claim(borrowDLQ))
	require.Equal(t, []BorrowRelease{releaseOf(env)}, outbox(f.m))
	removed := f.borrow(borrowDLQ, env)
	require.NoError(t, removed.Err())
	require.EqualValues(t, 1, removed.DeadLetterApplied, "a key waiting in the outbox is a no-op too")
	require.Empty(t, q.Ready)
	require.EqualValues(t, 1, q.LastMessage)
	require.Len(t, outbox(f.m), 1)
	requireBorrowState(t, f.m)

	require.NoError(t, f.clear(releaseOf(env)).Err())
	require.Empty(t, outbox(f.m))
	again := f.borrow(borrowDLQ, env)
	require.EqualValues(t, 1, again.DeadLetterApplied)
	require.Len(t, q.Ready, 1, "once cleared, the same key is a new message (an orphan at the custodian)")
	require.EqualValues(t, 2, q.LastMessage)
	requireBorrowState(t, f.m)

	// Several records in one command: the order and the bitmap follow the records.
	e2, e3 := f.env(borrowDLQ, 2), f.env(borrowDLQ, 3)
	mixed := f.borrow(borrowDLQ, e2, env, e3, e2)
	require.EqualValues(t, 4, mixed.Count)
	require.EqualValues(t, 0b1111, mixed.DeadLetterApplied)
	require.Len(t, q.Ready, 3)
	requireBorrowState(t, f.m)
}

func TestBorrowedDedupeBeatsTheCap(t *testing.T) {
	f := newBorrowFix(t)
	f.declare(borrowDLQ, false)
	env := f.env(borrowDLQ, 1)
	require.EqualValues(t, 1, f.borrow(borrowDLQ, env).DeadLetterApplied)
	f.m.state.splicedBytes = maxSplicedBytes - f.m.state.borrowedBytes
	retry := f.borrow(borrowDLQ, env)
	require.NoError(t, retry.Err())
	require.EqualValues(t, 1, retry.DeadLetterApplied, "an applied key is not charged again")
}

func TestBorrowedRemovalQueuesReleaseOnEveryPath(t *testing.T) {
	const dlx = "/borrow-dlx"
	for name, run := range map[string]func(f *borrowFix, envs [][]byte){
		"ack": func(f *borrowFix, envs [][]byte) {
			f.settle(borrowDLQ, AckMessage, f.claim(borrowDLQ))
		},
		"drop": func(f *borrowFix, envs [][]byte) {
			f.settle(borrowDLQ, DropMessage, f.claim(borrowDLQ))
		},
		"ack in a batch": func(f *borrowFix, envs [][]byte) {
			a, b := f.claim(borrowDLQ), f.claim(borrowDLQ)
			require.NoError(f.t, f.op(borrowDLQ, SettleBatch, func(c *QueueCommand) {
				c.Settlement, c.Attempts = AckMessage, []AttemptID{a, b}
			}).Err())
		},
		"purge": func(f *borrowFix, envs [][]byte) {
			require.EqualValues(f.t, len(envs), apply(f.t, f.m, QueueCommand{Kind: PurgeQueue, Queue: borrowDLQ, Incarnation: f.inc[borrowDLQ]}).Count)
		},
		"delete": func(f *borrowFix, envs [][]byte) {
			require.NoError(f.t, apply(f.t, f.m, QueueCommand{Kind: DeleteQueue, Queue: borrowDLQ, Incarnation: f.inc[borrowDLQ]}).Err())
		},
		"flights on delete": func(f *borrowFix, envs [][]byte) {
			f.claim(borrowDLQ)
			f.claim(borrowDLQ)
			require.NoError(f.t, apply(f.t, f.m, QueueCommand{Kind: DeleteQueue, Queue: borrowDLQ, Incarnation: f.inc[borrowDLQ]}).Err())
		},
		"session release requeues": func(f *borrowFix, envs [][]byte) {
			f.claim(borrowDLQ)
			require.NoError(f.t, f.op(borrowDLQ, ReleaseQueueSession, nil).Err())
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newBorrowFix(t)
			f.declare(borrowDLQ, name == "drop")
			envs := [][]byte{f.env(borrowDLQ, 1), f.env(borrowDLQ, 2), f.env(borrowDLQ, 3)}
			require.EqualValues(t, 0b111, f.borrow(borrowDLQ, envs...).DeadLetterApplied)
			before := f.m.state.borrowedBytes
			run(f, envs)
			requireBorrowState(t, f.m)
			if name == "session release requeues" {
				require.Empty(t, outbox(f.m), "a requeue keeps the message")
				require.Len(t, f.m.state.borrows, 3)
				return
			}
			if name == "drop" {
				require.Empty(t, outbox(f.m), "a dropped message with a dead-letter policy is only staged")
				require.Len(t, f.m.state.DeadLetters, 1)
				return
			}
			want := map[string]int{"ack": 1, "ack in a batch": 2, "purge": 3, "delete": 3, "flights on delete": 3}[name]
			require.Len(t, outbox(f.m), want)
			for _, r := range outbox(f.m) {
				r.asEnvelopeOf(t, envs)
			}
			require.Equal(t, before, f.m.state.borrowedBytes, "the charge moves from the message to the outbox")
			require.Len(t, f.m.state.borrows, 3-want)
			require.Len(t, f.m.state.releaseIndex, want)
		})
	}

	t.Run("second generation completion", func(t *testing.T) {
		f := newBorrowFix(t)
		f.declare(borrowDLQ, true)
		f.declare(dlx, false)
		env := f.env(borrowDLQ, 1)
		require.EqualValues(t, 1, f.borrow(borrowDLQ, env).DeadLetterApplied)
		f.settle(borrowDLQ, DropMessage, f.claim(borrowDLQ))
		require.Len(t, f.m.state.DeadLetters, 1)
		require.True(t, f.m.state.DeadLetters[1].Message.Borrowed)
		require.Len(t, f.m.state.borrows, 1, "a staged dead letter is still a live borrowed message")
		requireBorrowState(t, f.m)
		update := func(u DeadLetterUpdate) {
			data, err := EncodeDeadLetterUpdates([]DeadLetterUpdate{u})
			require.NoError(t, err)
			require.EqualValues(t, 1, mustDecode(t, f.m.Apply(data)).DeadLetterApplied)
		}
		update(DeadLetterUpdate{ID: 1, Plan: []string{dlx}})
		require.Empty(t, outbox(f.m))
		update(DeadLetterUpdate{ID: 1, Completed: dlx})
		require.Equal(t, []BorrowRelease{releaseOf(env)}, outbox(f.m))
		require.Empty(t, f.m.state.DeadLetters)
		requireBorrowState(t, f.m)
	})

	t.Run("drop of a dead letter sourced here", func(t *testing.T) {
		f := newBorrowFix(t)
		f.declare(borrowDLQ, true)
		env := f.env(borrowDLQ, 1)
		require.EqualValues(t, 1, f.borrow(borrowDLQ, env).DeadLetterApplied)
		f.settle(borrowDLQ, DropMessage, f.claim(borrowDLQ))
		require.Len(t, f.m.state.DeadLetters, 1)
		require.NoError(t, apply(t, f.m, QueueCommand{Kind: DeleteQueue, Queue: borrowDLQ, Incarnation: f.inc[borrowDLQ]}).Err())
		require.Empty(t, f.m.state.DeadLetters)
		require.Equal(t, []BorrowRelease{releaseOf(env)}, outbox(f.m))
		requireBorrowState(t, f.m)
		require.Equal(t, deleteCounters{}, deleteCountersOf(f.m))
	})
}

// asEnvelopeOf returns the envelope that produced the release.
func (r BorrowRelease) asEnvelopeOf(t *testing.T, envs [][]byte) []byte {
	t.Helper()
	for _, env := range envs {
		if releaseOf(env) == r {
			return env
		}
	}
	require.Fail(t, "release matches no envelope", "%v", r)
	return nil
}

func TestBorrowedCapAndAdmission(t *testing.T) {
	setup := func() (*borrowFix, []byte, []byte) {
		f := newBorrowFix(t)
		f.declare(borrowDLQ, false)
		return f, f.env(borrowDLQ, 1), f.env(borrowDLQ, 2)
	}
	t.Run("the heap cap is shared with splices", func(t *testing.T) {
		for name, c := range map[string]struct {
			slack  int
			accept bool
		}{"exact fit": {0, true}, "one byte short": {-1, false}, "one byte spare": {1, true}} {
			f, a, _ := setup()
			f.m.state.splicedBytes = maxSplicedBytes - uint64(len(a)) - uint64(c.slack)
			reply := f.borrow(borrowDLQ, a)
			if c.accept {
				require.NoError(t, reply.Err(), name)
				require.EqualValues(t, 1, reply.Count, name)
				require.EqualValues(t, len(a), f.m.state.borrowedBytes, name)
			} else {
				require.ErrorIs(t, reply.Err(), ErrCapacity, name)
				require.Zero(t, reply.Count, name)
				require.Zero(t, reply.DeadLetterApplied, name)
				require.Zero(t, f.m.state.borrowedBytes, name)
				require.Empty(t, f.m.state.Queues[borrowDLQ].Ready, name)
			}
			f.m.state.splicedBytes = 0
			requireBorrowState(t, f.m)
		}
	})
	t.Run("a later record can still fit", func(t *testing.T) {
		f, small, _ := setup()
		big := borrowedEnvelope(t, borrowDLQ, 9, 200, 4000)
		f.m.state.splicedBytes = maxSplicedBytes - uint64(len(small)) - 10
		reply := f.borrow(borrowDLQ, big, small)
		require.ErrorIs(t, reply.Err(), ErrCapacity, "the first failure is reported")
		require.EqualValues(t, 1, reply.Count)
		require.EqualValues(t, 0b10, reply.DeadLetterApplied)
		requireBorrowState(t, f.m)
	})
	t.Run("the body budget refuses with its own code", func(t *testing.T) {
		f, a, _ := setup()
		f.m.state.bodies = f.m.state.bodyCap()
		reply := f.borrow(borrowDLQ, a)
		require.ErrorIs(t, reply.Err(), ErrCapacity)
		require.Zero(t, reply.DeadLetterApplied)
		require.Empty(t, f.m.state.borrows)
		f.m.state.bodies = 0
		f.m.state.Queues[borrowDLQ].LastMessage = ^MessageID(0)
		require.ErrorIs(t, f.borrow(borrowDLQ, a).Err(), ErrIDsExhausted)
	})
	t.Run("a queue that is not durable refuses the command", func(t *testing.T) {
		f, a, _ := setup()
		const transient = "/borrow-transient"
		declared := apply(t, f.m, QueueCommand{Kind: DeclareQueue, Queue: transient})
		require.NoError(t, declared.Err())
		wire, err := EncodeBorrowedDeadLetters(transient, declared.Queue.Incarnation, [][]byte{f.env(transient, 1)})
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, f.m.Apply(wire)).Err(), ErrInvalidCommand)
		_ = a
		require.Empty(t, f.m.state.borrows)
	})
	t.Run("the queue must exist and match", func(t *testing.T) {
		f, a, _ := setup()
		const ghost = "/borrow-ghost"
		wire, err := EncodeBorrowedDeadLetters(ghost, 0, [][]byte{f.env(ghost, 1)})
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, f.m.Apply(wire)).Err(), ErrQueueNotFound)
		stale, err := EncodeBorrowedDeadLetters(borrowDLQ, f.inc[borrowDLQ]+5, [][]byte{a})
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, f.m.Apply(stale)).Err(), ErrQueueIncarnation)
	})
	t.Run("incarnation zero selects the current queue", func(t *testing.T) {
		f, a, _ := setup()
		old := f.inc[borrowDLQ]
		require.NoError(t, apply(t, f.m, QueueCommand{Kind: DeleteQueue, Queue: borrowDLQ, Incarnation: old}).Err())
		f.declare(borrowDLQ, false)
		require.NotEqual(t, old, f.inc[borrowDLQ])
		current, err := EncodeBorrowedDeadLetters(borrowDLQ, 0, [][]byte{a})
		require.NoError(t, err)
		reply := mustDecode(t, f.m.Apply(current))
		require.NoError(t, reply.Err())
		require.EqualValues(t, 1, reply.DeadLetterApplied)
		fenced, err := EncodeBorrowedDeadLetters(borrowDLQ, old, [][]byte{f.env(borrowDLQ, 2)})
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, f.m.Apply(fenced)).Err(), ErrQueueIncarnation, "a named incarnation still fences")
	})
}

// Live borrowed envelopes fill the shared heap cap on their own, and a shard
// that apply filled restores (restore is never stricter than apply).
func TestBorrowedEnvelopesFillTheHeapCap(t *testing.T) {
	f := newBorrowFix(t)
	f.declare(borrowDLQ, false)
	var refused bool
	var last []byte
	for id := uint64(1); !refused; id++ {
		var envs [][]byte
		for range 8 {
			last = borrowedEnvelope(t, borrowDLQ, id, 100, 4000)
			envs = append(envs, last)
			id++
		}
		reply := f.borrow(borrowDLQ, envs...)
		if reply.Code != "" {
			require.ErrorIs(t, reply.Err(), ErrCapacity)
			refused = true
		}
		require.LessOrEqual(t, f.m.state.borrowedBytes, uint64(maxSplicedBytes))
	}
	require.Greater(t, f.m.state.borrowedBytes+uint64(len(last)), uint64(maxSplicedBytes), "the refused envelope did not fit")
	requireBorrowState(t, f.m)
	state, refs, _ := capture(t, f.m)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, nil))
	require.Equal(t, f.m.state.borrowedBytes, restored.state.borrowedBytes)
}

func TestBorrowedVersionGate(t *testing.T) {
	for _, version := range []uint8{0, MachineVersionIndexed, MachineVersionRefMove} {
		m := &Machine{}
		if version != 0 {
			toVersion(t, m, version)
		}
		before := stateImage(t, m)
		// No queue exists: the gate must answer before the queue lookup.
		env := borrowedEnvelope(t, borrowDLQ, 1, 100, 20)
		publish, err := EncodeBorrowedDeadLetters(borrowDLQ, 0, [][]byte{env})
		require.NoError(t, err)
		clear, err := EncodeClearBorrowReleases([]BorrowRelease{releaseOf(env)})
		require.NoError(t, err)
		for name, wire := range map[string][]byte{"kind 26": publish, "kind 27": clear} {
			require.ErrorIs(t, mustDecode(t, m.Apply(wire)).Err(), ErrInvalidCommand, "version %d %s", version, name)
		}
		require.Equal(t, before, stateImage(t, m), "version %d", version)
	}
	f := newBorrowFix(t)
	env := f.env(borrowDLQ, 1)
	publish, err := EncodeBorrowedDeadLetters(borrowDLQ, 0, [][]byte{env})
	require.NoError(t, err)
	require.ErrorIs(t, mustDecode(t, f.m.Apply(publish)).Err(), ErrQueueNotFound, "version 3 gets as far as the queue")
	require.NoError(t, f.clear(releaseOf(env)).Err(), "kind 27 names no queue, so it must not reach the queue name check")
}

func TestBorrowedBatchCodec(t *testing.T) {
	f := newBorrowFix(t)
	envs := [][]byte{f.env(borrowDLQ, 1), f.env(borrowDLQ, 2)}
	wire, err := EncodeBorrowedDeadLetters(borrowDLQ, 9, envs)
	require.NoError(t, err)
	c, err := DecodeCommand(wire)
	require.NoError(t, err)
	require.Equal(t, PublishBorrowedDeadLetters, c.Kind)
	require.Equal(t, borrowDLQ, c.Queue)
	require.EqualValues(t, 9, c.Incarnation)
	want := binary.BigEndian.AppendUint32(nil, uint32(len(envs[0])))
	want = append(append(want, envs[0]...), binary.BigEndian.AppendUint32(nil, uint32(len(envs[1])))...)
	require.Equal(t, append(want, envs[1]...), c.Body)
	require.True(t, bytesHasPrefix(wire[framePrefix:], `{"Kind":26,`), "the pressure classifier keys on this prefix")

	t.Run("encoder rejects", func(t *testing.T) {
		many := make([][]byte, 33)
		for i := range many {
			many[i] = f.env(borrowDLQ, uint64(i+1))
		}
		wrongQueue := borrowedEnvelope(t, "/other", 1, 100, 20)
		huge := make([][]byte, 0, 9)
		for i := range 9 {
			huge = append(huge, borrowedEnvelope(t, borrowDLQ, uint64(i+1), 100, 4000))
		}
		for name, c := range map[string]struct {
			queue string
			envs  [][]byte
			err   error
		}{
			"no records":      {borrowDLQ, nil, ErrInvalidCommand},
			"33 records":      {borrowDLQ, many, ErrInvalidCommand},
			"bad queue name":  {"", envs, ErrInvalidCommand},
			"not an envelope": {borrowDLQ, [][]byte{[]byte("plain")}, ErrInvalidCommand},
			"wrong queue":     {borrowDLQ, [][]byte{wrongQueue}, ErrInvalidCommand},
			"empty record":    {borrowDLQ, [][]byte{nil}, ErrInvalidCommand},
			"over 32 KiB":     {borrowDLQ, huge, ErrCapacity},
		} {
			_, err := EncodeBorrowedDeadLetters(c.queue, 1, c.envs)
			require.ErrorIs(t, err, c.err, name)
		}
		_, err := EncodeBorrowedDeadLetters(borrowDLQ, 1, huge[:8])
		require.NoError(t, err, "eight 4 KiB records fit")
		require.Len(t, many[:32], 32)
		_, err = EncodeBorrowedDeadLetters(borrowDLQ, 1, many[:32])
		require.NoError(t, err, "32 records is the limit")
	})

	t.Run("decoder rejects forged frames", func(t *testing.T) {
		frame := func(mutate func(*QueueCommand), body []byte) []byte {
			command := QueueCommand{Kind: PublishBorrowedDeadLetters, Queue: borrowDLQ}
			if mutate != nil {
				mutate(&command)
			}
			out, err := encodeFrameHeader(command, len(body))
			require.NoError(t, err)
			return append(out, body...)
		}
		record := func(env []byte) []byte { return append(binary.BigEndian.AppendUint32(nil, uint32(len(env))), env...) }
		good := record(envs[0])
		wrongQueue := record(borrowedEnvelope(t, "/other", 1, 100, 20))
		bad := bytesClone(envs[0])
		bad[len(bad)-1] = 0
		for name, data := range map[string][]byte{
			"empty body":        frame(nil, nil),
			"short length":      frame(nil, good[:3]),
			"length too long":   frame(nil, append(binary.BigEndian.AppendUint32(nil, uint32(len(envs[0])+1)), envs[0]...)),
			"trailing bytes":    frame(nil, append(bytesClone(good), 0)),
			"not an envelope":   frame(nil, record([]byte("plain old bytes"))),
			"bad trailer":       frame(nil, record(bad)),
			"wrong queue":       frame(nil, wrongQueue),
			"bad queue name":    frame(func(c *QueueCommand) { c.Queue = "" }, good),
			"a session":         frame(func(c *QueueCommand) { c.Session = 1 }, good),
			"an owner":          frame(func(c *QueueCommand) { c.Owner = "o" }, good),
			"a move":            frame(func(c *QueueCommand) { c.DeadLetterMove = 1 }, good),
			"a machine version": frame(func(c *QueueCommand) { c.MachineVersion = 3 }, good),
			"an update list":    frame(func(c *QueueCommand) { c.DeadLetterUpdates = &[]DeadLetterUpdate{{ID: 1, Authorize: "a"}} }, good),
			"a reject time":     frame(func(c *QueueCommand) { c.RejectedAt = 5 }, good),
			"a packed frame":    append([]byte{packedPublishVersion}, frame(nil, good)[1:]...),
		} {
			_, err := DecodeCommand(data)
			require.ErrorIs(t, err, ErrInvalidCommand, name)
		}
		var oversize []byte
		for i := range 9 {
			oversize = append(oversize, record(borrowedEnvelope(t, borrowDLQ, uint64(i+1), 100, 4000))...)
		}
		require.Greater(t, len(oversize), MaxBorrowedBatchBytes)
		_, err := DecodeCommand(frame(nil, oversize))
		require.ErrorIs(t, err, ErrInvalidCommand, "over 32 KiB")
		_, err = DecodeCommand(frame(nil, oversize[:len(oversize)/9*8]))
		require.NoError(t, err, "eight 4 KiB records fit")
		many := make([]byte, 0, 33*len(good))
		for range 33 {
			many = append(many, good...)
		}
		_, err = DecodeCommand(frame(nil, many))
		require.ErrorIs(t, err, ErrInvalidCommand, "33 records")
		_, err = DecodeCommand(frame(nil, many[:32*len(good)]))
		require.NoError(t, err, "32 records")
	})
}

func bytesHasPrefix(b []byte, prefix string) bool {
	return len(b) >= len(prefix) && string(b[:len(prefix)]) == prefix
}

func TestClearBorrowReleasesCodec(t *testing.T) {
	releases := []BorrowRelease{{Custodian: 3, DeadLetter: 9, Queue: "q1", Bytes: 77}, {Custodian: 4, DeadLetter: 10, Queue: "queue-two"}}
	wire, err := EncodeClearBorrowReleases(releases)
	require.NoError(t, err)
	c, err := DecodeCommand(wire)
	require.NoError(t, err)
	require.Equal(t, ClearBorrowReleases, c.Kind)
	require.Empty(t, c.Queue)
	want := binary.BigEndian.AppendUint64(nil, 3)
	want = binary.BigEndian.AppendUint64(want, 9)
	want = append(append(want, 2), "q1"...)
	want = binary.BigEndian.AppendUint64(want, 4)
	want = binary.BigEndian.AppendUint64(want, 10)
	want = append(append(want, 9), "queue-two"...)
	require.Equal(t, want, c.Body, "records carry the key only: the outbox knows the bytes")

	long := make([]byte, 256)
	for i := range long {
		long[i] = 'x'
	}
	many := make([]BorrowRelease, 65)
	for i := range many {
		many[i] = BorrowRelease{Custodian: 1, DeadLetter: uint64(i + 1), Queue: "q"}
	}
	for name, in := range map[string][]BorrowRelease{
		"no records": nil, "65 records": many, "zero custodian": {{DeadLetter: 1, Queue: "q"}},
		"zero dead letter": {{Custodian: 1, Queue: "q"}}, "no queue": {{Custodian: 1, DeadLetter: 1}},
		"queue over 255": {{Custodian: 1, DeadLetter: 1, Queue: string(long)}},
		"bad utf8":       {{Custodian: 1, DeadLetter: 1, Queue: "\xff"}},
	} {
		_, err := EncodeClearBorrowReleases(in)
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
	_, err = EncodeClearBorrowReleases(many[:64])
	require.NoError(t, err, "64 records is the limit")

	frame := func(mutate func(*QueueCommand), body []byte) []byte {
		command := QueueCommand{Kind: ClearBorrowReleases}
		if mutate != nil {
			mutate(&command)
		}
		out, err := encodeFrameHeader(command, len(body))
		require.NoError(t, err)
		return append(out, body...)
	}
	one := want[:19]
	for name, data := range map[string][]byte{
		"empty body":     frame(nil, nil),
		"truncated":      frame(nil, one[:len(one)-1]),
		"trailing":       frame(nil, append(bytesClone(one), 1)),
		"zero length":    frame(nil, append(bytesClone(one[:16]), 0)),
		"zero key":       frame(nil, append(make([]byte, 16), append([]byte{1}, 'q')...)),
		"a queue":        frame(func(c *QueueCommand) { c.Queue = "q" }, one),
		"an incarnation": frame(func(c *QueueCommand) { c.Incarnation = 1 }, one),
		"a session":      frame(func(c *QueueCommand) { c.Session = 1 }, one),
		"a move":         frame(func(c *QueueCommand) { c.DeadLetterMove = 1 }, one),
		"a version":      frame(func(c *QueueCommand) { c.MachineVersion = 3 }, one),
		"bad utf8":       frame(nil, append(bytesClone(one[:16]), 1, 0xff)),
		"packed frame":   append([]byte{smallPackedPublishVersion}, frame(nil, one)[1:]...),
	} {
		_, err := DecodeCommand(data)
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
	var sixtyFive []byte
	for range 65 {
		sixtyFive = append(sixtyFive, one...)
	}
	_, err = DecodeCommand(frame(nil, sixtyFive))
	require.ErrorIs(t, err, ErrInvalidCommand, "65 records")
	_, err = DecodeCommand(frame(nil, sixtyFive[:64*len(one)]))
	require.NoError(t, err, "64 records")
}

func TestClearBorrowReleasesApply(t *testing.T) {
	f := newBorrowFix(t)
	f.declare(borrowDLQ, false)
	envs := [][]byte{f.env(borrowDLQ, 1), f.env(borrowDLQ, 2), f.env(borrowDLQ, 3)}
	require.EqualValues(t, 0b111, f.borrow(borrowDLQ, envs...).DeadLetterApplied)
	apply(t, f.m, QueueCommand{Kind: PurgeQueue, Queue: borrowDLQ, Incarnation: f.inc[borrowDLQ]})
	require.Len(t, outbox(f.m), 3)
	total := f.m.state.borrowedBytes
	require.EqualValues(t, len(envs[0])+len(envs[1])+len(envs[2]), total)

	// A command key without the outbox entry is ignored. The command's bytes
	// never matter: the outbox's own count is subtracted.
	ghost := BorrowRelease{Custodian: 99, DeadLetter: 1, Queue: borrowDLQ, Bytes: 1 << 30}
	require.NoError(t, f.clear(ghost).Err())
	require.Equal(t, total, f.m.state.borrowedBytes)
	require.Len(t, outbox(f.m), 3)

	forged := releaseOf(envs[1])
	forged.Bytes = 1
	require.NoError(t, f.clear(forged, forged).Err(), "a repeated key is a no-op")
	require.Equal(t, total-uint64(len(envs[1])), f.m.state.borrowedBytes)
	require.Equal(t, []BorrowRelease{releaseOf(envs[0]), releaseOf(envs[2])}, outbox(f.m))
	requireBorrowState(t, f.m)

	require.NoError(t, f.clear(releaseOf(envs[0]), releaseOf(envs[2])).Err())
	require.Empty(t, outbox(f.m))
	require.False(t, f.m.HasBorrowReleases())
	require.Zero(t, f.m.state.borrowedBytes)
	requireBorrowState(t, f.m)
}

func purgedOutbox(t *testing.T, f *borrowFix, count int) [][]byte {
	t.Helper()
	f.declare(borrowDLQ, false)
	var all [][]byte
	for start := 0; start < count; start += 20 {
		var batch [][]byte
		for id := start; id < min(start+20, count); id++ {
			batch = append(batch, f.env(borrowDLQ, uint64(id+1)))
		}
		require.EqualValues(t, 1<<len(batch)-1, f.borrow(borrowDLQ, batch...).DeadLetterApplied)
		all = append(all, batch...)
	}
	require.EqualValues(t, count, apply(t, f.m, QueueCommand{Kind: PurgeQueue, Queue: borrowDLQ, Incarnation: f.inc[borrowDLQ]}).Count)
	return all
}

func TestBorrowOutboxCompactsOnlyInApply(t *testing.T) {
	f := newBorrowFix(t)
	envs := purgedOutbox(t, f, 200)
	require.Len(t, f.m.state.BorrowReleases, 200)

	releases := func(from, to int) []BorrowRelease {
		var out []BorrowRelease
		for _, env := range envs[from:to] {
			out = append(out, releaseOf(env))
		}
		return out
	}
	require.NoError(t, f.clear(releases(0, 64)...).Err())
	require.Len(t, f.m.state.BorrowReleases, 200, "64 removed of 200: 128 < 200, so nothing compacts yet")
	require.Equal(t, 64, f.m.state.releaseRemoved)
	require.Len(t, outbox(f.m), 136)
	requireBorrowState(t, f.m)

	// Reading, capturing and snapshotting never rewrite the slice.
	f.m.HasBorrowReleases()
	encode, _ := f.m.CaptureBorrowReleasePage(0)
	_, err := encode()
	require.NoError(t, err)
	state, _, _ := capture(t, f.m)
	require.Len(t, f.m.state.BorrowReleases, 200)
	require.Equal(t, 64, f.m.state.releaseRemoved)

	// The snapshot holds the live entries only, so a restore starts compact.
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, nil, (&fakeJournal{}).retain))
	require.Len(t, restored.state.BorrowReleases, 136)
	require.Zero(t, restored.state.releaseRemoved)
	require.Equal(t, outbox(f.m), restored.state.BorrowReleases)
	requireBorrowState(t, restored)

	require.NoError(t, f.clear(releases(64, 128)...).Err())
	require.Equal(t, 72, len(f.m.state.BorrowReleases), "128 removed of 200 compacts in apply")
	require.Zero(t, f.m.state.releaseRemoved)
	require.Equal(t, releases(128, 200), f.m.state.BorrowReleases)
	requireBorrowState(t, f.m)
}

func TestCaptureBorrowReleasePage(t *testing.T) {
	f := newBorrowFix(t)
	envs := purgedOutbox(t, f, 150)
	page := func(after int) ([]BorrowRelease, int) {
		t.Helper()
		encode, next := f.m.CaptureBorrowReleasePage(after)
		frame, err := encode()
		require.NoError(t, err)
		releases, err := DecodeBorrowReleasePage(frame)
		require.NoError(t, err)
		return releases, next
	}
	var want []BorrowRelease
	for _, env := range envs {
		want = append(want, releaseOf(env))
	}
	first, next := page(0)
	require.Equal(t, want[:64], first, "a page is at most 64 entries in order")
	require.Equal(t, 64, next)
	second, next := page(next)
	require.Equal(t, want[64:128], second)
	third, next := page(next)
	require.Equal(t, want[128:], third)
	require.Zero(t, next, "the scan wrapped")

	// Negative and past-the-end cursors start over.
	for _, after := range []int{-5, len(f.m.state.BorrowReleases) + 1, 1 << 30} {
		got, _ := page(after)
		require.Equal(t, want[:64], got, "after=%d", after)
	}
	empty, next := page(len(f.m.state.BorrowReleases))
	require.Empty(t, empty, "a cursor at the end is a valid empty page")
	require.Zero(t, next)

	// A compaction can shorten the outbox below an old cursor: that restarts the scan.
	f.clearAll(want[:128]...)
	require.Len(t, f.m.state.BorrowReleases, 22)
	got, _ := page(128)
	require.Equal(t, want[128:], got, "a stale cursor re-scans instead of skipping live entries")

	// Removed entries are skipped.
	require.NoError(t, f.clear(want[130]).Err())
	got, _ = page(0)
	require.Len(t, got, 21)
	require.NotContains(t, got, want[130])
	require.True(t, f.m.HasBorrowReleases())
	require.NoError(t, f.clear(append(append([]BorrowRelease{}, want[128:130]...), want[131:]...)...).Err())
	require.False(t, f.m.HasBorrowReleases())
	got, next = page(0)
	require.Empty(t, got)
	require.Zero(t, next)
}

func TestDecodeBorrowReleasePageRejects(t *testing.T) {
	frameOf := func(v any) []byte { return mustFrame(t, v) }
	good := []BorrowRelease{{Custodian: 1, DeadLetter: 2, Queue: "q", Bytes: 3}}
	got, err := DecodeBorrowReleasePage(frameOf(good))
	require.NoError(t, err)
	require.Equal(t, good, got)
	many := make([]BorrowRelease, 65)
	for i := range many {
		many[i] = BorrowRelease{Custodian: 1, DeadLetter: 2, Queue: "q"}
	}
	for name, data := range map[string][]byte{
		"garbage":        []byte("garbage"),
		"too many":       frameOf(many),
		"zero custodian": frameOf([]BorrowRelease{{DeadLetter: 2, Queue: "q"}}),
		"zero dead":      frameOf([]BorrowRelease{{Custodian: 1, Queue: "q"}}),
		"bad queue":      frameOf([]BorrowRelease{{Custodian: 1, DeadLetter: 2}}),
	} {
		_, err := DecodeBorrowReleasePage(data)
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
	frame, err := encodeFrame(good, []byte("trailing"))
	require.NoError(t, err)
	_, err = DecodeBorrowReleasePage(frame)
	require.ErrorIs(t, err, ErrInvalidCommand, "a page carries no body")
}

// Kind 22 is the single-update command. Only the batch carries Lend and Release.
func TestSingleUpdateRejectsLendAndRelease(t *testing.T) {
	for name, update := range map[string]DeadLetterUpdate{
		"lend": {ID: 1, Lend: "a"}, "release": {ID: 1, Release: "a"},
	} {
		_, err := EncodeCommand(QueueCommand{Kind: UpdateDeadLetter, DeadLetter: &update})
		require.ErrorIs(t, err, ErrInvalidCommand, name)
		frame := mustFrameCommand(t, QueueCommand{Kind: UpdateDeadLetter, DeadLetter: &update})
		_, err = DecodeCommand(frame)
		require.ErrorIs(t, err, ErrInvalidCommand, name)
		require.ErrorIs(t, mustDecode(t, (&Machine{}).Apply(frame)).Err(), ErrInvalidCommand, name)
	}
	for name, update := range map[string]DeadLetterUpdate{
		"completed": {ID: 1, Completed: "a"}, "plan": {ID: 1, Plan: []string{"a"}},
	} {
		_, err := EncodeCommand(QueueCommand{Kind: UpdateDeadLetter, DeadLetter: &update})
		require.NoError(t, err, name)
	}
	_, err := EncodeCommand(QueueCommand{Kind: UpdateDeadLetter, DeadLetter: &DeadLetterUpdate{ID: 1, Authorize: "a"}})
	require.ErrorIs(t, err, ErrInvalidCommand, "authorize was already refused")
}

// mustFrameCommand frames a command's metadata without the encoder's checks.
func mustFrameCommand(t *testing.T, c QueueCommand) []byte {
	t.Helper()
	frame, err := encodeFrameHeader(c, 0)
	require.NoError(t, err)
	return frame
}

// A lent destination never completes by a same-shard move: its borrowed message
// would never exist, and no Release would ever arrive.
func TestSameShardMoveRefusesLentDestination(t *testing.T) {
	const target = "a"
	type kind struct {
		name string
		wire func(f *custodyFix, inc QueueID) []byte
	}
	kinds := []kind{
		{"kind 21", func(f *custodyFix, inc QueueID) []byte {
			wire, err := EncodeDeadLetterPublish(target, inc, f.ids[0], PublishRecord{Body: f.bodies[0]})
			require.NoError(t, err)
			return wire
		}},
		{"kind 22", func(f *custodyFix, inc QueueID) []byte {
			wire, err := EncodeDeadLetterPublishBatch(target, inc, []DeadLetterPublishRecord{{Move: f.ids[0], Record: PublishRecord{Body: f.bodies[0]}}})
			require.NoError(t, err)
			return wire
		}},
		{"kind 25", func(f *custodyFix, inc QueueID) []byte {
			size := uint64(len(f.bodies[0]) - 21)
			wire, err := EncodeDeadLetterRefMoves(target, inc, []DeadLetterRefRecord{{Move: f.ids[0], Skip: 21, Prefix: refPrefix(clusterpayload.RawEnvelope, 40, size, 3)}})
			require.NoError(t, err)
			return wire
		}},
	}
	for _, k := range kinds {
		t.Run(k.name+"/version 3 lent", func(t *testing.T) {
			f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, target, "b")
			inc := apply(t, f.m, QueueCommand{Kind: DeclareQueue, Queue: target, QueueSpec: QueueSpec{Durable: true}}).Queue.Incarnation
			require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: target}))
			before := stateImage(t, f.m)
			reply := mustDecode(t, f.m.Apply(k.wire(f, inc)))
			require.ErrorIs(t, reply.Err(), ErrInvalidCommand)
			require.Zero(t, reply.DeadLetterApplied, "the bit stays clear")
			require.Zero(t, reply.Count)
			require.Empty(t, f.m.state.Queues[target].Ready)
			require.Equal(t, before, stateImage(t, f.m), "nothing changed")
			require.Equal(t, []string{target}, f.entry(0).Lent)
			require.Equal(t, []string{target, "b"}, f.entry(0).Remaining)
		})
		t.Run(k.name+"/version 3 other destination", func(t *testing.T) {
			f := newCustodyFix(t, MachineVersionCrossLend, 1, 40<<10, target, "b")
			inc := apply(t, f.m, QueueCommand{Kind: DeclareQueue, Queue: target, QueueSpec: QueueSpec{Durable: true}}).Queue.Incarnation
			require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: "b"}))
			reply := mustDecode(t, f.m.Apply(k.wire(f, inc)))
			require.NoError(t, reply.Err(), "only the lent destination is refused")
			require.Len(t, f.m.state.Queues[target].Ready, 1)
			require.Equal(t, []string{"b"}, f.entry(0).Remaining)
		})
		t.Run(k.name+"/version 2 unchanged", func(t *testing.T) {
			f := newCustodyFix(t, MachineVersionRefMove, 1, 40<<10, target, "b")
			inc := apply(t, f.m, QueueCommand{Kind: DeclareQueue, Queue: target, QueueSpec: QueueSpec{Durable: true}}).Queue.Incarnation
			require.Zero(t, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: target}), "no lend exists below version 3")
			reply := mustDecode(t, f.m.Apply(k.wire(f, inc)))
			require.NoError(t, reply.Err())
			require.Len(t, f.m.state.Queues[target].Ready, 1)
		})
	}
}

// A borrowed message has no body to share, and a source never lends one.
func TestRefMoveRefusesBorrowedSource(t *testing.T) {
	f := newBorrowFix(t)
	const gen2 = "/borrow-gen2"
	f.declare(borrowDLQ, true)
	f.declare(gen2, false)
	env := f.env(borrowDLQ, 1)
	require.EqualValues(t, 1, f.borrow(borrowDLQ, env).DeadLetterApplied)
	f.settle(borrowDLQ, DropMessage, f.claim(borrowDLQ))
	data, err := EncodeDeadLetterUpdates([]DeadLetterUpdate{{ID: 1, Plan: []string{gen2}}})
	require.NoError(t, err)
	require.EqualValues(t, 1, mustDecode(t, f.m.Apply(data)).DeadLetterApplied)
	_, _, err = clusterpayload.ParseBorrowedEnvelope(env, maxMessageBytes)
	require.NoError(t, err)

	skip := 7 + int(env[1]) + int(env[2]) + int(binary.BigEndian.Uint32(env[3:7]))
	prefix := refPrefix(clusterpayload.RawEnvelope, 40, uint64(len(env)-skip), 5)
	wire, err := EncodeDeadLetterRefMoves(gen2, f.inc[gen2], []DeadLetterRefRecord{{Move: 1, Skip: uint32(skip), Prefix: prefix}})
	require.NoError(t, err)
	before := stateImage(t, f.m)
	reply := mustDecode(t, f.m.Apply(wire))
	require.ErrorIs(t, reply.Err(), ErrInvalidCommand)
	require.Zero(t, reply.DeadLetterApplied)
	require.Empty(t, f.m.state.Queues[gen2].Ready)
	require.Equal(t, before, stateImage(t, f.m), "the record is not applied")

	t.Run("a lend of a borrowed source is not applied", func(t *testing.T) {
		data, err := EncodeDeadLetterUpdates([]DeadLetterUpdate{{ID: 1, Lend: gen2}})
		require.NoError(t, err)
		require.Zero(t, mustDecode(t, f.m.Apply(data)).DeadLetterApplied)
		require.Empty(t, f.m.state.DeadLetters[1].Lent)
		require.Equal(t, before, stateImage(t, f.m))
	})
	t.Run("a copy of its resolved body still completes", func(t *testing.T) {
		stored, _ := borrowedStored(1, 200)
		wire, err := EncodeDeadLetterPublishBatch(gen2, f.inc[gen2], []DeadLetterPublishRecord{{Move: 1, Record: PublishRecord{Body: stored}}})
		require.NoError(t, err)
		reply := mustDecode(t, f.m.Apply(wire))
		require.NoError(t, reply.Err())
		require.EqualValues(t, 1, reply.DeadLetterApplied)
		require.Equal(t, []BorrowRelease{releaseOf(env)}, outbox(f.m), "completing the copy removes the borrowed message")
		requireBorrowState(t, f.m)
	})
}

// With a lender holding the body, a same-shard move into the last pending
// destination frees nothing, so it gets neither the final-copy body credit nor
// the spliced-cap credit for the source it will not remove (kind 25).
func TestRefMoveCreditExcludesLentSource(t *testing.T) {
	const first, second, remote = "/lent-1", "/lent-2", "/lent-remote"
	setup := func(t *testing.T, lent bool) (*spliceFix, PublishRecord, uint64) {
		f := newSpliceFix(t, spliceOpts{})
		f.declare(first, true)
		f.declare(second, false)
		record := rawRecord(4<<10, 77)
		f.publish(record)
		id := f.reject(queueName, 1)[0]
		f.plan(id, first)
		require.NoError(t, f.moveRefs(first, DeadLetterRefRecord{Move: id, Skip: 21, Prefix: validPrefix(record, 80, 1)}).Err())
		id = f.reject(first, 1)[0]
		f.m.state.Version = MachineVersionCrossLend
		plan := []string{second}
		if lent {
			plan = []string{second, remote}
		}
		f.plan(id, plan...)
		if lent {
			data, err := EncodeDeadLetterUpdates([]DeadLetterUpdate{{ID: id, Lend: remote}})
			require.NoError(t, err)
			require.EqualValues(t, 1, mustDecode(t, f.m.Apply(data)).DeadLetterApplied)
			data, err = EncodeDeadLetterUpdates([]DeadLetterUpdate{{ID: id, Completed: remote}})
			require.NoError(t, err)
			require.EqualValues(t, 1, mustDecode(t, f.m.Apply(data)).DeadLetterApplied)
			require.Equal(t, []string{second}, f.m.state.DeadLetters[id].Remaining)
			require.Equal(t, []string{remote}, f.m.state.DeadLetters[id].Lent)
		}
		return f, record, id
	}
	for _, lent := range []bool{false, true} {
		t.Run(map[bool]string{false: "no lender", true: "lender"}[lent]+"/spliced cap", func(t *testing.T) {
			f, record, id := setup(t, lent)
			// Skipping the whole 80 byte header leaves a payload of the original size: no net growth.
			pad := maxSplicedBytes - f.m.state.splicedBytes
			f.m.state.splicedBytes += pad
			reply := f.moveRefs(second, DeadLetterRefRecord{Move: id, Skip: 80, Prefix: validPrefix(record, 80, 2)})
			if lent {
				require.ErrorIs(t, reply.Err(), ErrCapacity, "the source stays, so its prefix is not given back")
				require.Empty(t, f.ready(second))
			} else {
				require.NoError(t, reply.Err())
				require.Len(t, f.ready(second), 1)
			}
		})
		t.Run(map[bool]string{false: "no lender", true: "lender"}[lent]+"/body credit", func(t *testing.T) {
			f, record, id := setup(t, lent)
			f.m.state.bodies = f.m.state.bodyCap() + maxDeadLetterReserve
			f.m.state.messages = f.m.state.messageCap()
			reply := f.moveRefs(second, DeadLetterRefRecord{Move: id, Skip: 80, Prefix: validPrefix(record, 80, 2)})
			if lent {
				require.ErrorIs(t, reply.Err(), ErrCapacity, "completing the move frees nothing while a lender holds the body")
				require.Empty(t, f.ready(second))
			} else {
				require.NoError(t, reply.Err())
				require.Len(t, f.ready(second), 1)
			}
		})
	}
}

func TestEstimatedSnapshotBytesCountsBorrowed(t *testing.T) {
	f := newBorrowFix(t)
	f.declare(borrowDLQ, false)
	base := f.m.EstimatedSnapshotBytes()
	envs := [][]byte{f.env(borrowDLQ, 1), f.env(borrowDLQ, 2)}
	require.EqualValues(t, 3, f.borrow(borrowDLQ, envs...).DeadLetterApplied)
	grown := f.m.EstimatedSnapshotBytes()
	require.GreaterOrEqual(t, grown-base, f.m.state.borrowedBytes)
	require.EqualValues(t, len(envs[0])+len(envs[1]), f.m.state.borrowedBytes)
	apply(t, f.m, QueueCommand{Kind: PurgeQueue, Queue: borrowDLQ, Incarnation: f.inc[borrowDLQ]})
	require.GreaterOrEqual(t, f.m.EstimatedSnapshotBytes()-base, f.m.state.borrowedBytes, "the outbox keeps its charge")
}
