package server

import (
	"errors"

	"github.com/maxpert/amqp-go/internal/wirebound"
	"github.com/tinylib/msgp/msgp"
)

// Bounded array types for the exchange wire (IO8 section 3.4). msgp's own decoder would size a
// slice from the wire count, so these refuse a count above the cap, or above the input left,
// before they allocate. An empty map is a valid zero struct, so the types that hold the
// bulk of the state (bindings and exchanges) decode one element at a time and refuse an
// element the machine would never hold, which keeps what they allocate in line with the input.
type (
	bindingList         []clusterBinding
	exchangeBindingList []clusterExchangeBinding
	targetList          []clusterTarget
	exchangeRecords     []clusterExchange
)

func (l bindingList) IsZero() bool         { return len(l) == 0 }
func (l exchangeBindingList) IsZero() bool { return len(l) == 0 }
func (l targetList) IsZero() bool          { return len(l) == 0 }
func (l exchangeRecords) IsZero() bool     { return len(l) == 0 }

var errIllegalExchangeRecord = errors.New("cluster exchange record the machine never holds")

// minBindingWire is the smallest legal binding on the wire: the target with a one byte queue name
// and incarnation 1, with the key and arguments omitted.
const minBindingWire = 11

// minExchangeBindingWire is the smallest legal exchange-to-exchange binding on the wire:
// map(1) + "d" + 1-byte destination string, with key and arguments omitted.
const minExchangeBindingWire = 5

func (l *bindingList) UnmarshalMsg(b []byte) ([]byte, error) {
	n, b, err := msgp.ReadArrayHeaderBytes(b)
	if err != nil {
		return b, err
	}
	if n > maxExchangeBindings {
		return b, msgp.ErrLimitExceeded
	}
	list := make(bindingList, 0, min(int(n), len(b)/minBindingWire))
	for i := range n {
		var binding clusterBinding
		if b, err = binding.UnmarshalMsg(b); err != nil {
			return b, msgp.WrapError(err, i)
		}
		if binding.Target.Queue == "" || binding.Target.Incarnation == 0 {
			return b, msgp.WrapError(errIllegalExchangeRecord, i)
		}
		list = append(list, binding)
	}
	*l = list
	return b, nil
}

func (l *exchangeBindingList) UnmarshalMsg(b []byte) ([]byte, error) {
	n, b, err := msgp.ReadArrayHeaderBytes(b)
	if err != nil {
		return b, err
	}
	if n > maxExchangeBindings {
		return b, msgp.ErrLimitExceeded
	}
	list := make(exchangeBindingList, 0, min(int(n), len(b)/minExchangeBindingWire))
	for i := range n {
		var binding clusterExchangeBinding
		if b, err = binding.UnmarshalMsg(b); err != nil {
			return b, msgp.WrapError(err, i)
		}
		if binding.Destination == "" || len(binding.Destination) > 255 || len(binding.Key) > 255 || len(binding.Arguments) > 64<<10 {
			return b, msgp.WrapError(errIllegalExchangeRecord, i)
		}
		list = append(list, binding)
	}
	*l = list
	return b, nil
}

func (l *targetList) UnmarshalMsg(b []byte) (rest []byte, err error) {
	*l, rest, err = wirebound.ReadSlice[clusterTarget](b, maxExchangeBindings)
	return rest, err
}

// UnmarshalMsg charges every exchange at exchangeRecordSize against the budget the machine
// admits (maxExchangeSnapshot less its framing) across all exchanges, so the bindings of
// every exchange together cannot decode to more than a legal state holds.
func (l *exchangeRecords) UnmarshalMsg(b []byte) ([]byte, error) {
	n, b, err := msgp.ReadArrayHeaderBytes(b)
	if err != nil {
		return b, err
	}
	if n > maxClusterExchanges {
		return b, msgp.ErrLimitExceeded
	}
	var list exchangeRecords
	used := 0
	for i := range n {
		var exchange clusterExchange
		if b, err = exchange.UnmarshalMsg(b); err != nil {
			return b, msgp.WrapError(err, i)
		}
		if exchange.Name == "" {
			return b, msgp.WrapError(errIllegalExchangeRecord, i)
		}
		if used += exchangeRecordSize(exchange); used > maxExchangeSnapshot-exchangeSnapshotFraming {
			return b, msgp.WrapError(msgp.ErrLimitExceeded, i)
		}
		list = append(list, exchange)
	}
	*l = list
	return b, nil
}

func (l bindingList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[clusterBinding](b, l)
}

func (l exchangeBindingList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[clusterExchangeBinding](b, l)
}

func (l targetList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[clusterTarget](b, l)
}

func (l exchangeRecords) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[clusterExchange](b, l)
}

func (l bindingList) Msgsize() int         { return wirebound.SliceSize[clusterBinding](l) }
func (l exchangeBindingList) Msgsize() int { return wirebound.SliceSize[clusterExchangeBinding](l) }
func (l targetList) Msgsize() int          { return wirebound.SliceSize[clusterTarget](l) }
func (l exchangeRecords) Msgsize() int     { return wirebound.SliceSize[clusterExchange](l) }

var (
	_ msgp.Unmarshaler = (*bindingList)(nil)
	_ msgp.Unmarshaler = (*exchangeBindingList)(nil)
	_ msgp.Unmarshaler = (*targetList)(nil)
	_ msgp.Unmarshaler = (*exchangeRecords)(nil)
)
