package clusterraft

import "github.com/maxpert/amqp-go/internal/wirebound"

const maxProcessRootNames = 65536

// Bounded types for the process root wire (IO8 section 3.4). msgp's own decoders would size a
// slice or map from the wire count, so these refuse a count above the cap, or above the input
// left, before they allocate.
type (
	nameList     []string
	nameGroupMap map[string]uint64
)

func (l *nameList) UnmarshalMsg(b []byte) (rest []byte, err error) {
	*l, rest, err = wirebound.ReadStrings(b, maxProcessRootNames)
	return rest, err
}

func (l nameList) MarshalMsg(b []byte) ([]byte, error) { return wirebound.AppendStrings(b, l), nil }

func (l nameList) Msgsize() int { return wirebound.StringsSize(l) }

// UnmarshalMsg decodes into a fresh map, so no entry survives from an earlier decode.
func (m *nameGroupMap) UnmarshalMsg(b []byte) (rest []byte, err error) {
	*m, rest, err = wirebound.ReadStringUint64Map(b, maxProcessRootNames)
	return rest, err
}

// MarshalMsg writes the keys sorted, so equal roots encode to equal bytes.
func (m nameGroupMap) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendStringUint64Map(b, m), nil
}

func (m nameGroupMap) Msgsize() int { return wirebound.StringUint64MapSize(m) }
