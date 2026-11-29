package fixture

import "github.com/tinylib/msgp/msgp"

// UnmarshalMsg here is a plain function, not a method.
func UnmarshalMsg(bts []byte) (o []byte, err error) {
	var a, b, c, d, e, f, g uint32
	a, bts, err = msgp.ReadArrayHeaderBytes(bts)
	if int(a) > 16 { // conversion around the header variable is fine
		return
	}
	_ = make([]byte, a)

	b, bts, err = msgp.ReadArrayHeaderBytes(bts)
	if (b) > limitConst { // a named constant is a bound
		return
	}
	_ = make([]byte, b)

	c, bts, err = msgp.ReadArrayHeaderBytes(bts)
	if c > bound() { // a call is not a constant bound
		return
	}
	_ = make([]byte, c)

	d, bts, err = msgp.ReadArrayHeaderBytes(bts)
	if d > 1.5 { // not an integer bound
		return
	}
	_ = make([]byte, d)

	e, bts, err = msgp.ReadArrayHeaderBytes(bts)
	if x.y > 3 || clamp(e, 1) > 3 { // neither side is a plain header variable
		return
	}
	_ = make([]byte, e)

	f, bts, err = msgp.ReadArrayHeaderBytes(bts)
	if f >= 3 { // only > and != count
		return
	}
	_ = make([]byte, f)

	_, bts, err = msgp.ReadArrayHeaderBytes(bts)
	g, bts, err = other.ReadArrayHeaderBytes(bts)
	_ = make([]byte, g)
	h, bts, err := msgp.ReadArrayHeaderBytes(bts)
	_ = h
	switch {
	case true:
	}
	return
}
