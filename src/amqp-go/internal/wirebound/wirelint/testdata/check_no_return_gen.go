package fixture

import "github.com/tinylib/msgp/msgp"

// The check doesn't stop execution, so the make still runs with the claimed size.
func (z *T) UnmarshalMsg(bts []byte) (o []byte, err error) {
	var zb0002 uint32
	zb0002, bts, err = msgp.ReadArrayHeaderBytes(bts)
	if err != nil {
		return
	}
	if zb0002 > 16 {
		err = msgp.ErrLimitExceeded
	}
	z.Free = make([]Item, zb0002)
	o = bts
	return
}
