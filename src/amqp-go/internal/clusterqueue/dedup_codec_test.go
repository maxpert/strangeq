package clusterqueue

import (
	"math"
	"reflect"
	"sync"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func codecTags() []PublishTag {
	return []PublishTag{
		{ID: EnqueuerID{1, 2}, Seq: 1, T: 0},
		{ID: EnqueuerID{1, 2}, Seq: 5, T: 9},
		{ID: EnqueuerID{0, 1}, Seq: 1, T: 1_700_000_000_000},
		{ID: EnqueuerID{1, 0}, Seq: math.MaxUint64, T: math.MaxInt64},
		{ID: EnqueuerID{math.MaxUint64, math.MaxUint64}, Seq: 10, T: math.MinInt64},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: -6},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: 1},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: 64},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: math.MaxUint8},
		{ID: EnqueuerID{0x1234567890abcdef, 0xfedcba0987654321}, Seq: 123456, T: 1_700_000_000_000},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, P: 4},
		{ID: EnqueuerID{3, 4}, Seq: math.MaxUint64, T: math.MinInt64, P: math.MaxUint64 - 1},
		{ID: EnqueuerID{math.MaxUint64, math.MaxUint64}, Seq: math.MaxUint64, T: math.MinInt64, P: math.MaxUint64, N: math.MaxUint8},
	}
}

func TestPublishTagMsgpRoundTrip(t *testing.T) {
	for _, tag := range codecTags() {
		wire, err := tag.MarshalMsg(nil)
		require.NoError(t, err)
		var back PublishTag
		rest, err := back.UnmarshalMsg(wire)
		require.NoError(t, err)
		require.Empty(t, rest)
		require.Equal(t, tag, back)

		command := QueueCommand{Kind: PublishDeadLetter, Queue: queueName, Incarnation: 7, DeadLetterMove: 9, Body: []byte("x"),
			CommandDedup: &CommandDedup{Publisher: tag, CopySource: 9}}
		if tag.N != 0 || tag.P != 0 {
			command.Kind, command.DeadLetterMove, command.Body = FencePublishes, 0, nil
			command.CommandDedup = &CommandDedup{Publisher: tag}
			command.Incarnation = 0
		}
		decoded, err := decodeFramedCommand(t, command)
		require.NoError(t, err)
		require.Equal(t, tag, decoded.PublisherTag(), "%+v", tag)
		require.Equal(t, command.copySource(), decoded.copySource())
	}
	var zero PublishTag
	require.True(t, zero.IsZero())
	require.False(t, codecTags()[0].IsZero())
}

// decodeFramedCommand frames c without the encoder's validation and decodes it as DecodeCommand
// would, minus the payload validation, so extreme tag values survive the trip.
func decodeFramedCommand(t *testing.T, c QueueCommand) (QueueCommand, error) {
	t.Helper()
	meta, err := c.MarshalMsg(nil)
	require.NoError(t, err)
	var back QueueCommand
	rest, err := back.UnmarshalMsg(meta)
	require.Empty(t, rest)
	return back, err
}

func TestTaggedPublishCarriesTheTagInItsMetadata(t *testing.T) {
	record := PublishRecord{Prefix: []byte("pre"), Body: []byte("hello")}
	for _, tag := range codecTags() {
		if tag.N != 0 || tag.Seq == 0 || tag.P >= tag.Seq || !tag.Tracked() {
			continue
		}
		got, err := EncodeTaggedPublishCommand(queueName, 7, record, tag)
		require.NoError(t, err)
		decoded, err := DecodeCommand(got)
		require.NoError(t, err)
		require.Equal(t, tag, decoded.PublisherTag())
		require.Equal(t, []byte("prehello"), decoded.Body)
	}
	copyOf := QueueCommand{Kind: PublishDeadLetter, Queue: queueName, Incarnation: 7, Body: []byte("x"), CommandDedup: &CommandDedup{CopySource: 9}, DeadLetterMove: 9}
	got, err := EncodeCommand(copyOf)
	require.NoError(t, err)
	decoded, err := DecodeCommand(got)
	require.NoError(t, err)
	require.EqualValues(t, 9, decoded.copySource())
}

// TestCodecIsStatelessAcrossGoroutines decodes and encodes unlike commands from several
// goroutines. Any field that survived in shared decode state would show up in a neighbor's result.
func TestCodecIsStatelessAcrossGoroutines(t *testing.T) {
	tag := PublishTag{ID: EnqueuerID{3, 4}, Seq: 5, T: 6}
	record := PublishRecord{Body: []byte("hello")}
	tagged, err := EncodeTaggedPublishCommand(queueName, 7, record, tag)
	require.NoError(t, err)
	untagged, err := EncodePublishCommand(queueName, 7, record)
	require.NoError(t, err)
	fence, err := EncodeFencePublishes(queueName, PublishTag{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: 2})
	require.NoError(t, err)
	assign, err := EncodeCommand(QueueCommand{Kind: SetAssignmentCredit, Queue: queueName, Incarnation: 1, Session: 1,
		Sequence: 1, Owner: "o", Prefetch: 5})
	require.NoError(t, err)
	invalid := mustCommandFrameBody(t, QueueCommand{Kind: PublishMessage, Queue: queueName,
		CommandDedup: &CommandDedup{Publisher: PublishTag{ID: EnqueuerID{1, 2}, Seq: 0, T: 1}}}, []byte("x"))

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 300 {
				c, err := DecodeCommand(tagged)
				require.NoError(t, err)
				require.Equal(t, tag, c.PublisherTag())
				_, err = DecodeCommand(invalid)
				require.ErrorIs(t, err, ErrInvalidCommand)
				c, err = DecodeCommand(untagged)
				require.NoError(t, err)
				require.True(t, c.PublisherTag().IsZero())
				require.Zero(t, c.copySource())
				c, err = DecodeCommand(assign)
				require.NoError(t, err)
				require.True(t, c.PublisherTag().IsZero())
				require.Equal(t, SetAssignmentCredit, c.Kind)
				c, err = DecodeCommand(fence)
				require.NoError(t, err)
				require.EqualValues(t, 2, c.PublisherTag().N)
				require.Empty(t, c.Body)

				again, err := EncodeTaggedPublishCommand(queueName, 7, record, tag)
				require.NoError(t, err)
				require.Equal(t, tagged, again)
				again, err = EncodePublishCommand(queueName, 7, record)
				require.NoError(t, err)
				require.Equal(t, untagged, again)
				again, err = EncodeCommand(QueueCommand{Kind: SetAssignmentCredit, Queue: queueName, Incarnation: 1,
					Session: 1, Sequence: 1, Owner: "o", Prefetch: 5})
				require.NoError(t, err)
				require.Equal(t, assign, again)
			}
		}()
	}
	wg.Wait()
}

// The tag and copy source sit behind one pointer so an untagged command stays
// in the 256-byte malloc class it had before they existed.
func TestQueueCommandStaysInItsSizeClass(t *testing.T) {
	require.LessOrEqual(t, unsafe.Sizeof(QueueCommand{}), uintptr(256))
	require.EqualValues(t, 64, unsafe.Sizeof(messageState{}))
}

func TestUntaggedDecodeAllocatesNoCommandDedup(t *testing.T) {
	record := PublishRecord{Body: []byte("hello")}
	untagged, err := EncodePublishCommand(queueName, 7, record)
	require.NoError(t, err)
	tagged, err := EncodeTaggedPublishCommand(queueName, 7, record, PublishTag{ID: EnqueuerID{1, 2}, Seq: 5, T: 9})
	require.NoError(t, err)

	c, err := DecodeCommand(untagged)
	require.NoError(t, err)
	require.Nil(t, c.CommandDedup)
	c, err = DecodeCommand(tagged)
	require.NoError(t, err)
	require.NotNil(t, c.CommandDedup)
	c, err = DecodeCommand(mustCommandFrameBody(t, QueueCommand{Kind: PublishMessage, Queue: queueName,
		CommandDedup: &CommandDedup{}}, []byte("x")))
	require.NoError(t, err)
	require.Nil(t, c.CommandDedup, "a zero member decodes as no member")

	var m Machine
	decode := func(data []byte) float64 {
		return testing.AllocsPerRun(200, func() {
			if _, err := m.decodeCommand(data); err != nil {
				t.Fatal(err)
			}
		})
	}
	require.Equal(t, decode(untagged)+1, decode(tagged), "only a tagged decode allocates the CommandDedup")
}

// The machine decodes into one inline command. It must not keep a command's
// body or tag alive past its apply, or a later command could inherit them.
func TestMachineDecodeTargetIsClearedAfterApply(t *testing.T) {
	var m Machine
	tag := PublishTag{ID: EnqueuerID{1, 2}, Seq: 5, T: 9}
	for _, data := range [][]byte{
		mustEncode(t, QueueCommand{Kind: DeclareQueue, Queue: queueName}),
		mustEncode(t, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("x"), CommandDedup: &CommandDedup{Publisher: tag}}),
		[]byte("not a command"),
	} {
		m.Apply(data)
		require.True(t, reflect.ValueOf(m.decoded).IsZero())
	}
}
