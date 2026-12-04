package server

//go:generate go run github.com/tinylib/msgp@v1.6.5 -file cluster_exchange_wire.go -o cluster_exchange_wire_gen.go -io=false -tests=false -unexported

import "github.com/maxpert/amqp-go/internal/clusterqueue"

//msgp:replace clusterqueue.QueueID with:uint64

type clusterTarget struct {
	Queue       string               `msg:"q"`
	Incarnation clusterqueue.QueueID `msg:"i"`
}

type clusterBinding struct {
	Target    clusterTarget `msg:"t"`
	Key       string        `msg:"k,omitempty"`
	Arguments []byte        `msg:"a,omitempty"`
}

type clusterExchangeBinding struct {
	Destination string `msg:"d"`
	Key         string `msg:"k,omitempty"`
	Arguments   []byte `msg:"a,omitempty"`
}

func (b clusterExchangeBinding) IsZero() bool {
	return b.Destination == "" && b.Key == "" && len(b.Arguments) == 0
}

type clusterExchange struct {
	Name             string              `msg:"n,omitempty"`
	Type             string              `msg:"t,omitempty"`
	Durable          bool                `msg:"d,omitempty"`
	AutoDelete       bool                `msg:"D,omitempty"`
	Internal         bool                `msg:"i,omitempty"`
	Arguments        []byte              `msg:"a,omitempty"`
	Bindings         bindingList         `msg:"b,omitzero"`
	ExchangeBindings exchangeBindingList `msg:"e,omitzero"`
}

type clusterExchangeCommand struct {
	Kind            string                 `msg:"k,omitempty"`
	Name            string                 `msg:"n,omitempty"`
	Exchange        clusterExchange        `msg:"x"`
	Binding         clusterBinding         `msg:"b"`
	ExchangeBinding clusterExchangeBinding `msg:"E,omitzero"`
	IfUnused        bool                   `msg:"u,omitempty"`
	Prune           targetList             `msg:"p,omitzero"`
}

// clusterExchangeReply answers one exchange command or query. Rev is the shard's exchange
// revision when the machine answered, whatever the answer: a gateway that returned a reply
// carrying Rev never routes a later publish on an older view of that shard.
type clusterExchangeReply struct {
	Code      string          `msg:"c,omitempty"`
	Exchange  clusterExchange `msg:"x"`
	Exchanges exchangeRecords `msg:"X,omitzero"`
	Rev       uint64          `msg:"r"`
}

// exchangeSnapshot lists the exchanges sorted by name; restore refuses any other order. Rev is
// the shard's exchange revision, so a replica restored from a snapshot and one that replayed
// the log hold the same revision at the same log index.
type exchangeSnapshot struct {
	Rev       uint64          `msg:"r"`
	Exchanges exchangeRecords `msg:"x,omitzero"`
}
