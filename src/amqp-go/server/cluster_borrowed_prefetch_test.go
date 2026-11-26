package server

import (
	"errors"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// claimReply submits a raw ClaimBatch for the DLQ session and returns the
// machine's reply, as a windowed claim's flight receives it.
func (r *borrowRig) claimReply(s *clusterSession, sequence uint64, limit uint32) []byte {
	r.t.Helper()
	command := s.command(clusterqueue.ClaimBatch)
	command.Sequence, command.ClaimLimit, command.ClaimBytes = sequence, limit, clusterqueue.MaxClaimBatchBytes
	encoded, err := clusterqueue.EncodeCommand(command)
	require.NoError(r.t, err)
	reply, err := r.df.Submit(r.t.Context(), borrowedDLQ, encoded)
	require.NoError(r.t, err)
	return reply
}

// A windowed claim's reply resolves its borrowed bodies before the dispatcher
// sees it, with one read per custodian and no retry. Orphans and bodies the
// read didn't serve stay borrowed for the dispatcher's own path.
func TestPrefetchBorrowedResolvesAClaimReply(t *testing.T) {
	r := newBorrowRig(t, 3, 1<<10, packRaw, false)
	r.publish(r.envs[0], r.orphan(), r.envs[1])
	require.NoError(t, r.db.PublishMessage("", borrowedDLQ, &protocol.Message{Body: []byte("plain"), MessageID: "p"}))
	r.publish(r.envs[2])
	s, err := r.db.openSession(t.Context(), borrowedDLQ, true, 16, false)
	require.NoError(t, err)

	before := r.df.readCalls()
	result, ok := r.db.prefetchBorrowed(r.claimReply(s, 1, 2))
	require.True(t, ok)
	require.Len(t, result.Deliveries, 2)
	require.Equal(t, 1, r.df.readCalls()-before, "one read for the custodian")
	message, err := decodeStoredClusterMessage(result.Deliveries[0].Body, result.Deliveries[0].Packed)
	require.NoError(t, err)
	requireSameMessage(t, r.want[0], message)
	require.True(t, isBorrowedEnvelope(result.Deliveries[1].Body), "the orphan is left for the dispatcher to ack")
	require.Zero(t, r.db.BorrowedOrphans(), "prefetching acks nothing")

	r.df.setFail(func(int) error { return errors.New("custodian unreachable") })
	before = r.df.readCalls()
	result, ok = r.db.prefetchBorrowed(r.claimReply(s, 2, 2))
	require.True(t, ok)
	require.Len(t, result.Deliveries, 2)
	require.Equal(t, 1, r.df.readCalls()-before, "a failed read isn't retried")
	require.True(t, isBorrowedEnvelope(result.Deliveries[0].Body), "an unread body stays borrowed")
	require.Equal(t, []byte("plain"), mustDecodeBody(t, result.Deliveries[1]))
	r.df.setFail(nil)

	_, ok = r.db.prefetchBorrowed(r.claimReply(s, 5, 1))
	require.False(t, ok, "a sequence gap is the session's to replay")
	_, ok = r.db.prefetchBorrowed([]byte("not a reply"))
	require.False(t, ok)
}

func mustDecodeBody(t *testing.T, d clusterqueue.Delivery) []byte {
	t.Helper()
	message, err := decodeStoredClusterMessage(d.Body, d.Packed)
	require.NoError(t, err)
	return message.Body
}
