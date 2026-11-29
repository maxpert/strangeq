package cluster

import (
	"errors"

	"github.com/maxpert/amqp-go/internal/wirebound"
	"github.com/tinylib/msgp/msgp"
)

// The bounded list types are declared outside wire.go so msgp treats them as named types and calls
// their methods. Each refuses a count above its cap, or above the input left, before allocating.
const (
	maxPeers      = 1024
	maxPlacements = 1024
	maxNonces     = 1024
)

var errUnsortedNonces = errors.New("view nonces must be strictly increasing by node ID")

type peerList []Peer

func (l *peerList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, b, err := wirebound.ReadSlice[Peer](b, maxPeers)
	*l = s
	return b, err
}
func (l peerList) MarshalMsg(b []byte) ([]byte, error) { return wirebound.AppendSlice[Peer](b, l) }
func (l peerList) Msgsize() int                        { return wirebound.SliceSize[Peer](l) }

type placementList []placement

func (l *placementList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, b, err := wirebound.ReadSlice[placement](b, maxPlacements)
	*l = s
	return b, err
}
func (l placementList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[placement](b, l)
}
func (l placementList) Msgsize() int { return wirebound.SliceSize[placement](l) }

// nonceList is sorted by node ID, and decoding refuses an unsorted or duplicated list.
type nonceList []nodeNonce

func (l *nonceList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, b, err := wirebound.ReadSlice[nodeNonce](b, maxNonces)
	if err != nil {
		*l = nil
		return b, err
	}
	for i := 1; i < len(s); i++ {
		if s[i].ID <= s[i-1].ID {
			*l = nil
			return b, errUnsortedNonces
		}
	}
	*l = s
	return b, nil
}
func (l nonceList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[nodeNonce](b, l)
}
func (l nonceList) Msgsize() int { return wirebound.SliceSize[nodeNonce](l) }

var (
	_ msgp.Unmarshaler = (*peerList)(nil)
	_ msgp.Unmarshaler = (*placementList)(nil)
	_ msgp.Unmarshaler = (*nonceList)(nil)
)
