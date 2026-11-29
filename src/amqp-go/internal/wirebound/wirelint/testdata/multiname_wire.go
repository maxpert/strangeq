package fixture

type Good struct {
	A []uint64 `msg:"a,limit=4"`
	B []uint64 `msg:"b,limit=4"`
}

// Names declared together lose their tags in msgp, so this must be refused.
type Bad struct {
	X    uint64   `msg:"x"`
	A, B []uint64 `msg:"ab,limit=4"`
}

type Nested struct {
	Inner struct {
		P, Q int
	}
	Good
}
