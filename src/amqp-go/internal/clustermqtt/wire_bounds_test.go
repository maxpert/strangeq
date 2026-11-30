package clustermqtt

import (
	"bytes"
	"testing"

	"github.com/maxpert/amqp-go/internal/wirebound/wirelint"
	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

func TestWireLintOnePerLine(t *testing.T) {
	wirelint.OnePerLine(t, "wire.go")
}

func TestWireLintHeadersBounded(t *testing.T) {
	wirelint.HeadersBounded(t, "wire_gen.go", "Subscriptions", "QoS2InboundPIDs", "Sessions", "Retained", "ExpiredQueues", "UserProperties")
}

func TestWireBoundsRefuseOversizedCounts(t *testing.T) {
	t.Run("sessionList exceeds max", func(t *testing.T) {
		raw := msgp.AppendArrayHeader(nil, uint32(maxWireSessions+1))
		var l sessionList
		_, err := l.UnmarshalMsg(raw)
		require.ErrorIs(t, err, msgp.ErrLimitExceeded)
	})

	t.Run("sessionList short bytes", func(t *testing.T) {
		raw := msgp.AppendArrayHeader(nil, 50)
		var l sessionList
		_, err := l.UnmarshalMsg(raw)
		require.ErrorIs(t, err, msgp.ErrShortBytes)
	})

	t.Run("retainedList exceeds max", func(t *testing.T) {
		raw := msgp.AppendArrayHeader(nil, uint32(maxWireRetained+1))
		var l retainedList
		_, err := l.UnmarshalMsg(raw)
		require.ErrorIs(t, err, msgp.ErrLimitExceeded)
	})

	t.Run("subscriptionList exceeds max", func(t *testing.T) {
		raw := msgp.AppendArrayHeader(nil, uint32(maxWireSubscriptions+1))
		var l subscriptionList
		_, err := l.UnmarshalMsg(raw)
		require.ErrorIs(t, err, msgp.ErrLimitExceeded)
	})

	t.Run("uint16List exceeds max", func(t *testing.T) {
		raw := msgp.AppendArrayHeader(nil, uint32(maxWireQoS2PIDs+1))
		var l uint16List
		_, err := l.UnmarshalMsg(raw)
		require.ErrorIs(t, err, msgp.ErrLimitExceeded)
	})

	t.Run("uint16List short bytes", func(t *testing.T) {
		raw := msgp.AppendArrayHeader(nil, 100)
		var l uint16List
		_, err := l.UnmarshalMsg(raw)
		require.ErrorIs(t, err, msgp.ErrShortBytes)
	})

	t.Run("queueIdentityList exceeds max", func(t *testing.T) {
		raw := msgp.AppendArrayHeader(nil, uint32(maxWireSessions+1))
		var l queueIdentityList
		_, err := l.UnmarshalMsg(raw)
		require.ErrorIs(t, err, msgp.ErrLimitExceeded)
	})

	t.Run("will user properties exceed max", func(t *testing.T) {
		raw := msgp.AppendArrayHeader(nil, uint32(maxWireWillUserProperties+1))
		var l willUserPropertyList
		_, err := l.UnmarshalMsg(raw)
		require.ErrorIs(t, err, msgp.ErrLimitExceeded)
	})
}

func TestWireBoundsRejectUnsortedLists(t *testing.T) {
	t.Run("unsorted sessions", func(t *testing.T) {
		raw, err := (sessionList{
			{ClientID: "b", OwnerNodeID: 1, Epoch: 1},
			{ClientID: "a", OwnerNodeID: 1, Epoch: 1},
		}).MarshalMsg(nil)
		require.NoError(t, err)
		var out sessionList
		_, err = out.UnmarshalMsg(raw)
		require.ErrorIs(t, err, errUnsortedSessions)
	})

	t.Run("duplicate retained topics", func(t *testing.T) {
		raw, err := (retainedList{
			{Topic: "a/b", Payload: []byte("1")},
			{Topic: "a/b", Payload: []byte("2")},
		}).MarshalMsg(nil)
		require.NoError(t, err)
		var out retainedList
		_, err = out.UnmarshalMsg(raw)
		require.ErrorIs(t, err, errUnsortedRetained)
	})

	t.Run("unsorted subscriptions", func(t *testing.T) {
		raw, err := (subscriptionList{
			{Filter: "z/#", QoS: 1},
			{Filter: "a/+", QoS: 1},
		}).MarshalMsg(nil)
		require.NoError(t, err)
		var out subscriptionList
		_, err = out.UnmarshalMsg(raw)
		require.ErrorIs(t, err, errUnsortedSubscriptions)
	})

	t.Run("unsorted qos2 pids", func(t *testing.T) {
		raw, err := (uint16List{10, 5}).MarshalMsg(nil)
		require.NoError(t, err)
		var out uint16List
		_, err = out.UnmarshalMsg(raw)
		require.ErrorIs(t, err, errUnsortedQoS2PIDs)
	})
}

func TestWireRejectsTrailingBytes(t *testing.T) {
	cmdBytes, err := EncodeCommand(Command{
		Op:     OpExpire,
		Expire: &ExpireCmd{NowUnixNS: 1234},
	})
	require.NoError(t, err)
	_, err = DecodeCommand(append(cmdBytes, 0x00))
	require.ErrorIs(t, err, ErrInvalidCommand)

	repBytes := EncodeReply(Reply{Epoch: 7, SessionEpoch: 2})
	_, err = DecodeReply(append(repBytes, 0x01))
	require.ErrorIs(t, err, ErrTrailingBytes)

	m := NewMachine(nil)
	snap, err := m.Snapshot()
	require.NoError(t, err)
	require.Error(t, m.Restore(append(snap, 0xFF)))
}

func TestWireCommandAndSnapshotRoundTrip(t *testing.T) {
	m := NewMachine(nil)
	apply := func(cmd Command) Reply {
		raw, err := EncodeCommand(cmd)
		require.NoError(t, err)
		rep, err := DecodeReply(m.Apply(raw))
		require.NoError(t, err)
		require.Empty(t, rep.Error)
		return rep
	}

	r1 := apply(Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "client-1",
			OwnerNodeID:     1,
			CleanSession:    false,
			SessionExpiryNS: 60_000_000_000,
			Will: &WillRecord{
				Topic:            "status/client-1",
				Payload:          []byte("offline"),
				QoS:              1,
				Retain:           true,
				DelayIntervalSec: 5,
				PayloadFormat:    1,
				HasPayloadFormat: true,
				ContentType:      "text/plain",
				ResponseTopic:    "resp/1",
				CorrelationData:  []byte{1, 2, 3},
			},
			NowUnixNS: 1_000,
		},
	})
	require.Equal(t, uint64(1), r1.SessionEpoch)

	apply(Command{
		Op: OpSetSubscription,
		SetSubscription: &SetSubscriptionCmd{
			ClientID: "client-1",
			Epoch:    r1.SessionEpoch,
			Subscription: SubscriptionRecord{
				Filter:            "sensors/+/temp",
				QoS:               2,
				NoLocal:           true,
				RetainAsPublished: true,
				RetainHandling:    1,
				SubID:             42,
			},
			NowUnixNS: 2_000,
		},
	})
	apply(Command{
		Op: OpRecordQoS2Inbound,
		RecordQoS2Inbound: &QoS2InboundCmd{
			ClientID:  "client-1",
			Epoch:     r1.SessionEpoch,
			PacketID:  99,
			NowUnixNS: 3_000,
		},
	})
	apply(Command{
		Op: OpSetRetained,
		SetRetained: &SetRetainedCmd{
			Topic:            "sensors/room1/temp",
			Payload:          []byte("22.5"),
			QoS:              1,
			ExpiresAtNS:      50_000,
			PayloadFormat:    1,
			HasPayloadFormat: true,
			ContentType:      "text/plain",
			ResponseTopic:    "sensors/resp",
			CorrelationData:  []byte("corr"),
			NowUnixNS:        4_000,
		},
	})

	snap1, err := m.Snapshot()
	require.NoError(t, err)

	m2 := NewMachine(nil)
	require.NoError(t, m2.Restore(snap1))

	snap2, err := m2.Snapshot()
	require.NoError(t, err)
	require.True(t, bytes.Equal(snap1, snap2), "snapshots must be byte-identical after restore")
}
