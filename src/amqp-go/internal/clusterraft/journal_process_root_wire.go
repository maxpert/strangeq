package clusterraft

//go:generate go run github.com/tinylib/msgp@v1.6.5 -file journal_process_root_wire.go -o journal_process_root_wire_gen.go -io=false -tests=false -unexported

// processRecoveryRoot is the body of a process root file; a CRC32C of the encoded map trails it.
type processRecoveryRoot struct {
	Version        uint32       `msg:"v"`
	Boot           string       `msg:"b"`
	Epoch          string       `msg:"e"`
	Manifest       []byte       `msg:"m"`
	End            int64        `msg:"n"`
	Next           uint64       `msg:"x"`
	Snapshots      nameList     `msg:"s"`
	SnapshotGroups nameGroupMap `msg:"g"`
}
