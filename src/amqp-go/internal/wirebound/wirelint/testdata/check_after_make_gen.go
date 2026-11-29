package fixture

import "github.com/tinylib/msgp/msgp"

// The limit check comes after the allocation, so it protects nothing.
func (z *T) UnmarshalMsg(bts []byte) (o []byte, err error) {
	var zb0002 uint32
	zb0002, bts, err = msgp.ReadArrayHeaderBytes(bts)
	if err != nil {
		return
	}
	z.Free = make([]Item, zb0002)
	if zb0002 > 16 {
		err = msgp.ErrLimitExceeded
		return
	}
	o = bts
	return
}
