package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The stateless bit is part of a dead-letter delivery only: MarkStateless
// sets it on one and refuses any other command, and a frame that carries it on
// another kind does not decode.
func TestStatelessFlagOnlyOnDeadLetterDeliveries(t *testing.T) {
	delivery, err := EncodeDeadLetterPublish(queueName, 1, 0, PublishRecord{Body: []byte("dead")})
	require.NoError(t, err)
	require.NoError(t, MarkStateless(delivery))
	c, err := DecodeCommand(delivery)
	require.NoError(t, err)
	require.True(t, c.stateless())

	other, err := EncodeCommand(QueueCommand{Kind: ExpireSessions})
	require.NoError(t, err)
	require.ErrorIs(t, MarkStateless(other), ErrInvalidCommand)
	other[2] |= flagStateless
	_, err = DecodeCommand(other)
	require.ErrorIs(t, err, ErrInvalidCommand, "a forged stateless bit on another kind is refused")
}
