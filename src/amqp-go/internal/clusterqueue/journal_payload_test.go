package clusterqueue

import (
	"bytes"
	"errors"
	"io"
	"math"
	"math/bits"
	"os"
	"os/exec"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

type countedCommandSource struct {
	*bytes.Reader
	reads int
}

func (s *countedCommandSource) ReadAt(data []byte, offset int64) (int, error) {
	s.reads++
	return s.Reader.ReadAt(data, offset)
}

// The command is the whole span, as in a journal-backed source.
func (s *countedCommandSource) JournalSpan() (int64, int64, int64) { return 0, s.Size(), 0 }

func (s *countedCommandSource) SpanHolds() clusterproposal.SpanHolds { return nopSpanHolds{} }

func TestJournaledBatchKeepsBodiesOffHeapAndReadsOnlyForReply(t *testing.T) {
	cold, session := claimBatchFixture(t, 2)
	hot, _ := claimBatchFixture(t, 2)
	first, second := bytes.Repeat([]byte{0x03}, 64<<10), bytes.Repeat([]byte{0xfe}, 64<<10)
	wire, err := EncodePublishBatch(queueName, session.Incarnation, [][]byte{first, second})
	require.NoError(t, err)
	hot.Apply(wire)
	stored := bytes.Clone(wire)
	source := &countedCommandSource{Reader: bytes.NewReader(stored)}
	if m, ok := any(cold).(interface {
		ApplyJournaled([]byte, bool, io.ReaderAt) ([]byte, error)
	}); ok {
		reply, err := m.ApplyJournaled(wire, false, source)
		require.NoError(t, err)
		require.Empty(t, reply)
	} else {
		cold.Apply(wire)
	}

	require.EqualValues(t, len(first)+len(second), cold.state.bodies, "logical capacity includes cold bytes")
	ready := cold.state.Queues[queueName].Ready
	require.Len(t, ready, 2)
	require.Empty(t, ready[0].Body, "a durable body must not retain a heap buffer")
	require.Empty(t, ready[1].Body, "a durable batch must not retain its input frame")
	require.Zero(t, source.reads, "applying a durable publish does not read its own command from disk")
	clear(wire)

	session.Sequence = 1
	claim := claimBatchRequest(t, session, 2, 1<<20)
	want := hot.Apply(claim)
	_, err = cold.ApplyCommitted(claim, false)
	require.NoError(t, err)
	require.Zero(t, source.reads, "a follower applies the claim without reading its response bodies")
	reply, err := cold.ApplyCommitted(claim, true)
	require.NoError(t, err)
	require.Equal(t, 2, source.reads)
	require.Equal(t, want, reply, "retry returns the identical attempts and payloads")
	reads := source.reads
	state, refs := capture(t, cold)
	require.Equal(t, reads, source.reads, "checkpoint construction reads no body")
	require.Len(t, refs, 2, "a snapshot names its bodies by ref")
	require.Less(t, len(state), len(first), "a snapshot carries no body bytes")
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, holdsFrom(func(start, end int64) (io.ReaderAt, func(), error) {
		return source, func() {}, nil
	})))
	require.Equal(t, want, restored.Apply(claim))
	flights := cold.state.Queues[queueName].Sessions[session.Session].Flights
	require.Empty(t, flights[1].Body, "checkpoint construction must not retain a temporary copy")

	// Damage the second range in the fixture's private durable image. Both
	// reads must fail locally even though length and attempts still match.
	offset := bytes.Index(stored, second)
	require.Greater(t, offset, 0)
	stored[offset] ^= 1
	reply, err = cold.ApplyCommitted(claim, true)
	require.Error(t, err)
	require.Empty(t, reply)
	require.Empty(t, flights[1].Body, "a read failure must release the first temporary body")
}

func TestCapturedJournalClaimOwnsTheCommittedReplyUntilEncoding(t *testing.T) {
	machine, session := claimBatchFixture(t, 2)
	hot, _ := claimBatchFixture(t, 2)
	first, second := bytes.Repeat([]byte{0x21}, 64<<10), bytes.Repeat([]byte{0x43}, 64<<10)
	publish, err := EncodePublishBatch(queueName, session.Incarnation, [][]byte{first, second})
	require.NoError(t, err)
	hot.Apply(publish)
	source := &countedCommandSource{Reader: bytes.NewReader(bytes.Clone(publish))}
	_, err = machine.ApplyJournaled(publish, false, source)
	require.NoError(t, err)
	session.Sequence = 1
	claim := claimBatchRequest(t, session, 2, 1<<20)
	want := hot.Apply(claim)

	var encode func() ([]byte, error)
	var inline []byte
	if capturer, ok := any(machine).(interface {
		ApplyJournaledReply([]byte, bool, io.ReaderAt) ([]byte, func() ([]byte, error), error)
	}); ok {
		inline, encode, err = capturer.ApplyJournaledReply(claim, true, nil)
	} else {
		inline, err = machine.ApplyCommitted(claim, true)
	}
	require.NoError(t, err)
	require.Zero(t, source.reads, "capturing the committed claim must leave cold body reads for the encoder")
	require.Empty(t, inline)
	require.NotNil(t, encode)

	ack := session
	ack.Kind, ack.Sequence, ack.Attempt = AckMessage, 2, 1
	require.NoError(t, apply(t, machine, ack).Err())
	purge := QueueCommand{Kind: PurgeQueue, Queue: queueName, Incarnation: session.Incarnation}
	require.NoError(t, apply(t, machine, purge).Err())
	reply, err := encode()
	require.NoError(t, err)
	require.Equal(t, 2, source.reads)
	require.Equal(t, want, reply, "the encoder must use captured attempts and bytes after later session state")
}

type failingJournalRetain struct {
	*bytes.Reader
	cause error
}

func (s failingJournalRetain) JournalSpan() (int64, int64, int64) { return 0, s.Size(), 0 }

func (s failingJournalRetain) SpanHolds() clusterproposal.SpanHolds {
	return failHolds(func() error { return s.cause })
}

func TestJournaledSessionPublishSurfacesStorageFailure(t *testing.T) {
	for _, wantReply := range []bool{true, false} {
		machine, session := claimBatchFixture(t, 2)
		session.Kind = PublishMessage
		session.Sequence = 1
		session.Body = bytes.Repeat([]byte{0xfb}, 64<<10)
		wire, err := EncodeCommand(session)
		require.NoError(t, err)

		cause := errors.New("journal body ownership unavailable")
		body, encode, err := machine.ApplyJournaledReply(wire, wantReply, failingJournalRetain{bytes.NewReader(wire), cause})
		require.ErrorIs(t, err, cause)
		require.Empty(t, body)
		require.Nil(t, encode)
		queue := machine.state.Queues[queueName]
		require.Empty(t, queue.Ready)
		require.Zero(t, queue.Sessions[session.Session].Sequence)
		require.NoError(t, apply(t, machine, session).Err(), "a recovered replica can apply the same sequence")
		require.Len(t, queue.Ready, 1)
	}
}

// TestJournalPayloadBuilds32Bit keeps the linux/386 release target compiling:
// 32-bit int cannot hold math.MaxUint32, so size checks must widen first.
func TestJournalPayloadBuilds32Bit(t *testing.T) {
	if testing.Short() {
		t.Skip("cross-compiles the package")
	}
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go tool not on PATH")
	}
	cmd := exec.Command(goTool, "build", "-o", os.DevNull, ".")
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH=386", "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "linux/386 build failed:\n%s", out)
}

func TestJournalBodyRefRejectsSizesBeyondUint32(t *testing.T) {
	if bits.UintSize < 64 {
		t.Skip("int cannot express a size beyond uint32")
	}
	origin := journalBodyOrigin{}
	source := &spanSource{start: 0, end: 1 << 40, base: 0}
	oversize := uint64(math.MaxUint32) + 1
	_, err := origin.bodyRef(source, int(oversize))
	require.Error(t, err)
	ref, err := origin.bodyRef(source, 1<<20)
	require.NoError(t, err)
	require.EqualValues(t, 1<<20, ref.Size)
}
