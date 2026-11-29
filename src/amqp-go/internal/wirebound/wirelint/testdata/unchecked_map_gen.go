package fixture

import "github.com/tinylib/msgp/msgp"

// UnmarshalMsg uses a map header as the size hint of make(map) with no limit check.
func (z *T) UnmarshalMsg(bts []byte) (o []byte, err error) {
	var zb0005 uint32
	zb0005, bts, err = msgp.ReadMapHeaderBytes(bts)
	if err != nil {
		err = msgp.WrapError(err, "M")
		return
	}
	z.M = make(map[string]uint64, zb0005)
	o = bts
	return
}
