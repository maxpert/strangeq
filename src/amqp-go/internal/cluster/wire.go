//go:generate go run github.com/tinylib/msgp@v1.6.5 -file wire.go -o wire_gen.go -io=false -tests=false -unexported

package cluster

// Every field is declared on its own line: msgp drops the tag and limit= of a field declared together
// with another (`A, B T`).

type Peer struct {
	ID      uint64 `msg:"i"`
	Address string `msg:"a"`
}

type placement struct {
	Group    uint64   `msg:"g"`
	Index    uint64   `msg:"x"`
	Voters   []uint64 `msg:"v,limit=4"`
	Learners []uint64 `msg:"l,limit=1"`
}

type nodeNonce struct {
	ID    uint64 `msg:"i"`
	Nonce string `msg:"n"`
}

// viewWire is the encoded form of view. Its nonces are an ID-sorted slice so equal views encode to
// equal bytes.
type viewWire struct {
	Cluster       string        `msg:"c"`
	Shards        uint64        `msg:"s"`
	Epoch         uint64        `msg:"e"`
	Nodes         peerList      `msg:"n"`
	Placements    placementList `msg:"p"`
	Catalog       placement     `msg:"k"`
	CatalogTarget []uint64      `msg:"t,limit=3"`
	Nonces        nonceList     `msg:"o"`
	Draining      nodeIDList    `msg:"d,omitempty"`
	Retired       nonceList     `msg:"x,omitempty"`
}

type catalogCommand struct {
	Join         *Peer      `msg:"j,omitempty"`
	Nonce        string     `msg:"o,omitempty"`
	Report       *placement `msg:"r,omitempty"`
	ActivateSeed *Peer      `msg:"a,omitempty"`
	DrainNode    uint64     `msg:"d,omitempty"`
	UndrainNode  uint64     `msg:"u,omitempty"`
	RemoveNode   uint64     `msg:"m,omitempty"`
}

type catalogReply struct {
	View  viewWire `msg:"v"`
	Error string   `msg:"e,omitempty"`
}

type catalogSnapshot struct {
	Version uint16   `msg:"v"`
	View    viewWire `msg:"w"`
}

type identity struct {
	Local   bool   `msg:"l,omitempty"`
	Peer    Peer   `msg:"p"`
	Cluster string `msg:"c"`
	Shards  uint64 `msg:"s"`
	Seeds   []Peer `msg:"d,limit=3"`
	Nonce   string `msg:"n,omitempty"`
}

type peerActivation struct {
	Peer   Peer   `msg:"p"`
	Listen string `msg:"l"`
}
