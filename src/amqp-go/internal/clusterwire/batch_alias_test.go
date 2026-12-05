package clusterwire

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

// A follower's hot payload cache keeps the entry data a received append
// decoded into, long after the receive buffer is reused. So decoded entries
// must own their bytes: clearing the buffer must not change a single one.
func TestDecodedAppendEntriesDoNotAliasTheReceiveBuffer(t *testing.T) {
	first, second := bytes.Repeat([]byte{0x6b}, 64<<10), bytes.Repeat([]byte{0xd2}, 32<<10)
	app := &raftpb.Message{
		Type: raftpb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(4)),
		Entries: []*raftpb.Entry{
			{Term: new(uint64(4)), Index: new(uint64(10)), Data: bytes.Clone(first)},
			{Term: new(uint64(4)), Index: new(uint64(11)), Data: bytes.Clone(second)},
		},
	}
	heartbeat := &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(4))}
	body, err := encodeBatch(7, []*raftpb.Message{app, heartbeat}, 1<<20)
	require.NoError(t, err)

	decoded, err := decodeMessages(body[10:], 2)
	require.NoError(t, err)
	clear(body)
	entries := decoded[0].GetEntries()
	require.Len(t, entries, 2)
	require.Equal(t, first, entries[0].GetData(), "the first entry's data changed with the receive buffer")
	require.Equal(t, second, entries[1].GetData(), "the second entry's data changed with the receive buffer")
}
