package server

import (
	"testing"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// expirationCaptureBroker records the message a publish hands the broker.
type expirationCaptureBroker struct {
	UnifiedBroker
	got *protocol.Message
}

func (b *expirationCaptureBroker) PublishMessageAdmitted(_, _ string, m *protocol.Message) (protocol.DepthGate, error) {
	b.got = m
	return nil, nil
}

func (b *expirationCaptureBroker) PublishMessageAsyncConfirm(_, _ string, m *protocol.Message, _ func(error), _ protocol.PublishLeaseToken) (bool, protocol.DepthGate, error) {
	b.got = m
	return false, nil, nil
}

// The AMQP publish handler parses the expiration once, for its 406 check, and
// hands the broker the parsed value: the TTL path reads it instead of parsing
// again. Changing Expiration after the hand-off shows which one is read.
func TestPublishRecordsTheParsedExpiration(t *testing.T) {
	srv := newTransactionTestServer(t)
	capture := &expirationCaptureBroker{UnifiedBroker: srv.Broker}
	srv.Broker = capture
	conn, _ := newPipeConnWithFrames(t)
	conn.Channels.Store(uint16(1), protocol.NewChannel(1, conn))

	pm := makeDurablePendingMessage("", "q", "m")
	pm.Header.PropertyFlags |= protocol.FlagExpiration
	pm.Header.Expiration = "60000"
	require.NoError(t, srv.processCompleteMessage(conn, 1, pm))
	require.NotNil(t, capture.got, "the publish reached the broker")

	capture.got.Expiration = "1"
	ms, ok := capture.got.ExpirationMillis()
	require.True(t, ok)
	require.EqualValues(t, 60000, ms, "the handler's parse is recorded, so the broker does not parse again")
}
