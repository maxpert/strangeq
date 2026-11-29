package clusterwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestEncodeBatchIntoReusesBuffer(t *testing.T) {
	msg1 := &raftpb.Message{
		Type: raftpb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(3)),
		Entries: []*raftpb.Entry{{Term: new(uint64(3)), Index: new(uint64(9)), Data: []byte("payload-one")}},
	}
	msg2 := &raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(3)),
	}
	msgs := []*raftpb.Message{msg1, msg2}

	fresh, err := encodeBatchInto(nil, 42, msgs, 1<<20)
	require.NoError(t, err)

	// Undersized dst allocates a new buffer.
	small := make([]byte, 0, len(fresh)-1)
	out, err := encodeBatchInto(small, 42, msgs, 1<<20)
	require.NoError(t, err)
	require.Equal(t, fresh, out)

	// Sufficient capacity reuses dst without reallocating.
	reusable := make([]byte, len(fresh)+32)
	reusable[len(fresh)] = 0x7f
	out, err = encodeBatchInto(reusable[:0], 42, msgs, 1<<20)
	require.NoError(t, err)
	require.Equal(t, fresh, out)
	require.Same(t, &reusable[0], &out[0])
	require.Equal(t, byte(0x7f), reusable[len(fresh)])

	group, decoded, err := decodeBatch(out)
	require.NoError(t, err)
	require.Equal(t, uint64(42), group)
	require.Len(t, decoded, len(msgs))
	for i := range msgs {
		require.True(t, proto.Equal(msgs[i], decoded[i]))
	}

	// Validation errors.
	_, err = encodeBatchInto(nil, 0, msgs, 1<<20)
	require.ErrorIs(t, err, errBatch)
	_, err = encodeBatchInto(nil, 1, nil, 1<<20)
	require.ErrorIs(t, err, errBatch)
	_, err = encodeBatchInto(nil, 1, []*raftpb.Message{nil}, 1<<20)
	require.ErrorIs(t, err, errBatch)
	_, err = encodeBatchInto(nil, 1, []*raftpb.Message{{}}, 1<<20)
	require.ErrorIs(t, err, errBatch)
	_, err = encodeBatchInto(nil, 1, msgs, int64(len(fresh)-1))
	require.ErrorIs(t, err, ErrTooLarge)
}

func FuzzDecodeBatch(f *testing.F) {
	msg1 := &raftpb.Message{
		Type: raftpb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(4)),
		Entries: []*raftpb.Entry{{Term: new(uint64(4)), Index: new(uint64(10)), Data: []byte("entry-data")}},
	}
	msg2 := &raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(4)),
	}
	validOne, err := encodeBatch(7, []*raftpb.Message{msg1}, 1<<20)
	require.NoError(f, err)
	validTwo, err := encodeBatch(99, []*raftpb.Message{msg1, msg2}, 1<<20)
	require.NoError(f, err)

	f.Add([]byte(nil))
	f.Add(make([]byte, 10))
	f.Add(validOne)
	f.Add(validTwo)
	f.Add(append(bytes.Clone(validOne), 0x00))

	zeroGroup := bytes.Clone(validOne)
	binary.BigEndian.PutUint64(zeroGroup[:8], 0)
	f.Add(zeroGroup)

	zeroCount := bytes.Clone(validOne)
	binary.BigEndian.PutUint16(zeroCount[8:10], 0)
	f.Add(zeroCount)

	f.Fuzz(func(t *testing.T, data []byte) {
		group, msgs, err := decodeBatch(data)
		if err != nil {
			return
		}
		require.NotZero(t, group)
		require.NotEmpty(t, msgs)
		require.LessOrEqual(t, len(msgs), maxBatch)

		reencoded, encErr := encodeBatch(group, msgs, math.MaxInt64)
		if encErr == nil {
			group2, msgs2, err2 := decodeBatch(reencoded)
			require.NoError(t, err2)
			require.Equal(t, group, group2)
			require.Len(t, msgs2, len(msgs))
			for i := range msgs {
				require.True(t, proto.Equal(msgs[i], msgs2[i]))
			}
		}
	})
}

func FuzzDecodeSnapshotChunk(f *testing.F) {
	emptyChunk, err := encodeSnapshotChunk(sampleChunk(0))
	require.NoError(f, err)
	smallChunk, err := encodeSnapshotChunk(sampleChunk(64))
	require.NoError(f, err)
	exactEnd := sampleChunk(16)
	exactEnd.Offset, exactEnd.Total = 84, 100
	exactChunk, err := encodeSnapshotChunk(exactEnd)
	require.NoError(f, err)

	badCRC := bytes.Clone(smallChunk)
	badCRC[len(badCRC)-1] ^= 0xff

	f.Add([]byte(nil))
	f.Add(make([]byte, snapshotHeaderBytes-1))
	f.Add(emptyChunk)
	f.Add(smallChunk)
	f.Add(exactChunk)
	f.Add(badCRC)

	f.Fuzz(func(t *testing.T, data []byte) {
		chunk, err := decodeSnapshotChunk(data)
		if err != nil {
			return
		}
		require.LessOrEqual(t, len(chunk.Data), MaxSnapshotChunkData)
		require.LessOrEqual(t, chunk.Offset, chunk.Total)
		require.LessOrEqual(t, uint64(len(chunk.Data)), chunk.Total-chunk.Offset)

		reencoded, encErr := encodeSnapshotChunk(chunk)
		require.NoError(t, encErr)
		require.Equal(t, data, reencoded)
	})
}
