package cluster

import (
	"testing"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// A frame gathers the queued packets of one group up to 1 MiB and 16
// messages, and hands back the first packet it could not take.
func TestRaftSendBatchGathersOneGroupUpToAFrame(t *testing.T) {
	message := func() *pb.Message { return &pb.Message{} }
	fill := func(packets ...packet) chan packet {
		queue := make(chan packet, 128)
		for _, p := range packets {
			queue <- p
		}
		return queue
	}
	var slot [16]*pb.Message
	first := message()

	slot[0] = first
	batch, charged, ahead := gatherRaftSendBatch(fill(packet{1, message(), 20}, packet{1, message(), 30}), 1, slot[:1], 10)
	require.Len(t, batch, 3)
	require.Same(t, first, batch[0], "the first packet leads its frame")
	require.EqualValues(t, 60, charged)
	require.Nil(t, ahead.msg)

	other := message()
	batch, charged, ahead = gatherRaftSendBatch(fill(packet{1, message(), 20}, packet{9, other, 30}, packet{1, message(), 5}), 1, slot[:1], 10)
	require.Len(t, batch, 2, "another group's packet ends the frame")
	require.EqualValues(t, 30, charged)
	require.Same(t, other, ahead.msg, "and is handed back, not lost")
	require.EqualValues(t, 9, ahead.group)

	big := message()
	batch, charged, ahead = gatherRaftSendBatch(fill(packet{1, big, 1 << 20}), 1, slot[:1], 10)
	require.Len(t, batch, 1, "a packet that would pass 1 MiB starts the next frame")
	require.EqualValues(t, 10, charged)
	require.Same(t, big, ahead.msg)

	batch, _, ahead = gatherRaftSendBatch(fill(), 1, slot[:1], 2<<20)
	require.Len(t, batch, 1, "a first packet above the target travels alone")
	require.Nil(t, ahead.msg)

	var many []packet
	for range 20 {
		many = append(many, packet{1, message(), 1})
	}
	queue := fill(many...)
	batch, charged, ahead = gatherRaftSendBatch(queue, 1, slot[:1], 1)
	require.Len(t, batch, 16)
	require.EqualValues(t, 16, charged)
	require.Nil(t, ahead.msg)
	require.Len(t, queue, 5, "what is past 16 messages stays queued")
}
