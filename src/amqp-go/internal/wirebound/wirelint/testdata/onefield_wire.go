package fixture

type Embedded struct{ N uint64 }

type OneEach struct {
	Embedded
	A []uint64 `msg:"a"`
	B []uint64 `msg:"b"`
	C struct {
		D uint64 `msg:"d"`
	}
}
