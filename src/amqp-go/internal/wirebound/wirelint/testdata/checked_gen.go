package fixture

import "github.com/tinylib/msgp/msgp"

// UnmarshalMsg is the shape msgp v1.6.5 generates for limit= fields, a fixed-length array and a
// bounded named type.
func (z *T) UnmarshalMsg(bts []byte) (o []byte, err error) {
	var field []byte
	_ = field
	var zb0001 uint32
	zb0001, bts, err = msgp.ReadMapHeaderBytes(bts)
	if err != nil {
		err = msgp.WrapError(err)
		return
	}
	for zb0001 > 0 {
		zb0001--
		field, bts, err = msgp.ReadMapKeyZC(bts)
		if err != nil {
			err = msgp.WrapError(err)
			return
		}
		switch msgp.UnsafeString(field) {
		case "s":
			var zb0002 uint32
			zb0002, bts, err = msgp.ReadArrayHeaderBytes(bts)
			if err != nil {
				err = msgp.WrapError(err, "Small")
				return
			}
			if zb0002 > 16 {
				err = msgp.ErrLimitExceeded
				return
			}
			if cap(z.Small) >= int(zb0002) {
				z.Small = (z.Small)[:zb0002]
			} else {
				z.Small = make([]uint64, zb0002)
			}
			for za0001 := range z.Small {
				z.Small[za0001], bts, err = msgp.ReadUint64Bytes(bts)
				if err != nil {
					err = msgp.WrapError(err, "Small", za0001)
					return
				}
			}
		case "m":
			var zb0005 uint32
			zb0005, bts, err = msgp.ReadMapHeaderBytes(bts)
			if err != nil {
				err = msgp.WrapError(err, "M")
				return
			}
			if zb0005 > 8 {
				err = msgp.ErrLimitExceeded
				return
			}
			if z.M == nil {
				z.M = make(map[string]uint64, zb0005)
			} else if len(z.M) > 0 {
				clear(z.M)
			}
			for zb0005 > 0 {
				zb0005--
				var za0003 string
				var za0004 uint64
				za0003, bts, err = msgp.ReadStringBytes(bts)
				if err != nil {
					return
				}
				za0004, bts, err = msgp.ReadUint64Bytes(bts)
				if err != nil {
					return
				}
				z.M[za0003] = za0004
			}
		case "f":
			var zb0006 uint32
			zb0006, bts, err = msgp.ReadArrayHeaderBytes(bts)
			if err != nil {
				return
			}
			if zb0006 != 4 {
				err = msgp.ArrayError{Wanted: 4, Got: zb0006}
				return
			}
			z.Fixed = make([]byte, zb0006)
		case "i":
			bts, err = z.Infos.UnmarshalMsg(bts)
			if err != nil {
				err = msgp.WrapError(err, "Infos")
				return
			}
		case "n":
			bts, err = (&z.Names).UnmarshalMsg(bts)
			if err != nil {
				err = msgp.WrapError(err, "Names")
				return
			}
		default:
			bts, err = msgp.Skip(bts)
			if err != nil {
				err = msgp.WrapError(err)
				return
			}
		}
	}
	o = bts
	return
}
