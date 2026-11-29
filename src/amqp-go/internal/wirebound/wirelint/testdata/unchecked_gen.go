package fixture

import "github.com/tinylib/msgp/msgp"

// UnmarshalMsg reads an array header and sizes a make from it with no limit check.
func (z *T) UnmarshalMsg(bts []byte) (o []byte, err error) {
	var zb0002 uint32
	zb0002, bts, err = msgp.ReadArrayHeaderBytes(bts)
	if err != nil {
		err = msgp.WrapError(err, "Free")
		return
	}
	if cap(z.Free) >= int(zb0002) {
		z.Free = (z.Free)[:zb0002]
	} else {
		z.Free = make([]Item, zb0002)
	}
	o = bts
	return
}
