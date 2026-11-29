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

type clusterExchangeReply struct {
	Code      string          `msg:"c,omitempty"`
	Exchange  clusterExchange `msg:"x"`
	Exchanges exchangeRecords `msg:"X,omitzero"`
}

// exchangeSnapshot lists the exchanges sorted by name; restore refuses any other order.
type exchangeSnapshot struct {
	Exchanges exchangeRecords `msg:"x,omitzero"`
}
