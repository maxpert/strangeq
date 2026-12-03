package clustermqtt

import (
	"errors"

	"github.com/maxpert/amqp-go/internal/wirebound"
	"github.com/tinylib/msgp/msgp"
)

// Hard wire-decode caps enforced before allocating any slice.
const (
	maxWireSessions           = 100_000
	maxWireRetained           = 100_000
	maxWireSubscriptions      = 1_024
	maxWireQoS2PIDs           = 4_096
	maxWireWillUserProperties = 1_024
	maxWireIDs                = 4_096
)

var (
	errUnsortedSessions        = errors.New("clustermqtt: snapshot sessions must be strictly increasing by client ID")
	errUnsortedRetained        = errors.New("clustermqtt: snapshot retained messages must be strictly increasing by topic")
	errUnsortedSubscriptions   = errors.New("clustermqtt: subscriptions must be strictly increasing by filter")
	errUnsortedQoS2PIDs        = errors.New("clustermqtt: QoS 2 inbound packet IDs must be strictly increasing")
	errUnsortedQoS2Outgoing    = errors.New("clustermqtt: QoS 2 outgoing records must be strictly increasing by packet ID")
	errUnsortedQueueIdentities = errors.New("clustermqtt: queue identities must be strictly increasing by client ID")
)

type qos2OutgoingList []qos2OutgoingWire

func (l *qos2OutgoingList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, b, err := wirebound.ReadSliceChecked[qos2OutgoingWire](b, maxWireQoS2PIDs, func(prev, cur *qos2OutgoingWire) error {
		if prev != nil && cur.PacketID <= prev.PacketID {
			return errUnsortedQoS2Outgoing
		}
		return nil
	})
	*l = s
	return b, err
}

func (l qos2OutgoingList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[qos2OutgoingWire](b, l)
}

func (l qos2OutgoingList) Msgsize() int {
	return wirebound.SliceSize[qos2OutgoingWire](l)
}

type subscriptionList []subscriptionWire

type willUserPropertyList []willUserPropertyWire

func (l *willUserPropertyList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, b, err := wirebound.ReadSliceChecked[willUserPropertyWire](b, maxWireWillUserProperties, func(_, _ *willUserPropertyWire) error {
		return nil
	})
	*l = s
	return b, err
}

func (l willUserPropertyList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[willUserPropertyWire](b, l)
}

func (l willUserPropertyList) Msgsize() int {
	return wirebound.SliceSize[willUserPropertyWire](l)
}

func (l *subscriptionList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, b, err := wirebound.ReadSliceChecked[subscriptionWire](b, maxWireSubscriptions, func(prev, cur *subscriptionWire) error {
		if prev != nil && cur.Filter <= prev.Filter {
			return errUnsortedSubscriptions
		}
		return nil
	})
	*l = s
	return b, err
}

func (l subscriptionList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[subscriptionWire](b, l)
}

func (l subscriptionList) Msgsize() int {
	return wirebound.SliceSize[subscriptionWire](l)
}

type uint16List []uint16

func (l *uint16List) UnmarshalMsg(b []byte) ([]byte, error) {
	n, rest, err := msgp.ReadArrayHeaderBytes(b)
	if err != nil {
		return b, msgp.WrapError(err)
	}
	if n > maxWireQoS2PIDs {
		return b, msgp.ErrLimitExceeded
	}
	if uint64(n) > uint64(len(rest)) {
		return b, msgp.ErrShortBytes
	}
	if n == 0 {
		*l = nil
		return rest, nil
	}
	s := make([]uint16, n)
	for i := range s {
		var v uint16
		v, rest, err = msgp.ReadUint16Bytes(rest)
		if err != nil {
			*l = nil
			return rest, msgp.WrapError(err, i)
		}
		if i > 0 && v <= s[i-1] {
			*l = nil
			return rest, msgp.WrapError(errUnsortedQoS2PIDs, i)
		}
		s[i] = v
	}
	*l = s
	return rest, nil
}

func (l uint16List) MarshalMsg(b []byte) ([]byte, error) {
	b = msgp.AppendArrayHeader(b, uint32(len(l)))
	for _, v := range l {
		b = msgp.AppendUint16(b, v)
	}
	return b, nil
}

func (l uint16List) Msgsize() int {
	return msgp.ArrayHeaderSize + len(l)*msgp.Uint16Size
}

// idList is a strictly increasing list of non-zero IDs: snapshot node IDs, or
// the shards a claim may place its session queue on.
type idList []uint64

var errUnsortedIDs = errors.New("clustermqtt: IDs must be strictly increasing and non-zero")

func (l *idList) UnmarshalMsg(b []byte) ([]byte, error) {
	n, rest, err := msgp.ReadArrayHeaderBytes(b)
	if err != nil {
		return b, msgp.WrapError(err)
	}
	if n > maxWireIDs {
		return b, msgp.ErrLimitExceeded
	}
	if uint64(n) > uint64(len(rest)) {
		return b, msgp.ErrShortBytes
	}
	if n == 0 {
		*l = nil
		return rest, nil
	}
	s := make([]uint64, n)
	for i := range s {
		var v uint64
		v, rest, err = msgp.ReadUint64Bytes(rest)
		if err != nil {
			*l = nil
			return rest, msgp.WrapError(err, i)
		}
		if v == 0 || i > 0 && v <= s[i-1] {
			*l = nil
			return rest, msgp.WrapError(errUnsortedIDs, i)
		}
		s[i] = v
	}
	*l = s
	return rest, nil
}

func (l idList) MarshalMsg(b []byte) ([]byte, error) {
	b = msgp.AppendArrayHeader(b, uint32(len(l))) // #nosec G115 -- bounded by maxWireIDs on decode; one entry per cluster node.
	for _, v := range l {
		b = msgp.AppendUint64(b, v)
	}
	return b, nil
}

func (l idList) Msgsize() int {
	return msgp.ArrayHeaderSize + len(l)*msgp.Uint64Size
}

type sessionList []sessionWire

func (l *sessionList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, b, err := wirebound.ReadSliceChecked[sessionWire](b, maxWireSessions, func(prev, cur *sessionWire) error {
		if prev != nil && cur.ClientID <= prev.ClientID {
			return errUnsortedSessions
		}
		return nil
	})
	*l = s
	return b, err
}

func (l sessionList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[sessionWire](b, l)
}

func (l sessionList) Msgsize() int {
	return wirebound.SliceSize[sessionWire](l)
}

type retainedList []retainedWire

func (l *retainedList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, b, err := wirebound.ReadSliceChecked[retainedWire](b, maxWireRetained, func(prev, cur *retainedWire) error {
		if prev != nil && cur.Topic <= prev.Topic {
			return errUnsortedRetained
		}
		return nil
	})
	*l = s
	return b, err
}

func (l retainedList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[retainedWire](b, l)
}

func (l retainedList) Msgsize() int {
	return wirebound.SliceSize[retainedWire](l)
}

type queueIdentityList []queueIdentityWire

func (l *queueIdentityList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, b, err := wirebound.ReadSliceChecked[queueIdentityWire](b, maxWireSessions, func(prev, cur *queueIdentityWire) error {
		if prev != nil && cur.ClientID <= prev.ClientID {
			return errUnsortedQueueIdentities
		}
		return nil
	})
	*l = s
	return b, err
}

func (l queueIdentityList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[queueIdentityWire](b, l)
}

func (l queueIdentityList) Msgsize() int {
	return wirebound.SliceSize[queueIdentityWire](l)
}

var (
	_ msgp.Unmarshaler = (*subscriptionList)(nil)
	_ msgp.Unmarshaler = (*uint16List)(nil)
	_ msgp.Unmarshaler = (*sessionList)(nil)
	_ msgp.Unmarshaler = (*retainedList)(nil)
	_ msgp.Unmarshaler = (*queueIdentityList)(nil)
	_ msgp.Unmarshaler = (*willUserPropertyList)(nil)
)
