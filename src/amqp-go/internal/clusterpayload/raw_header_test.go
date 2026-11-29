package clusterpayload

import "testing"

func TestRawHeaderLen(t *testing.T) {
	header := frame(RawEnvelope, "ex", "rk", 30, 0xAA)
	for name, tc := range map[string]struct {
		in   []byte
		want int
	}{
		"exact header":        {header, len(header)},
		"header then body":    {append(append([]byte{}, header...), 1, 2, 3), len(header)},
		"partial header":      {header[:len(header)-1], 0},
		"short":               {header[:6], 0},
		"empty":               {nil, 0},
		"packed envelope":     {frame(PackedEnvelope, "ex", "rk", 30, 0xAA), 0},
		"borrowed envelope":   {frame(BorrowedEnvelope, "ex", "rk", 30, 0xAA), 0},
		"no exchange or key":  {frame(RawEnvelope, "", "", 14, 0), 21},
		"longest short names": {frame(RawEnvelope, string(make([]byte, 255)), string(make([]byte, 255)), 14, 0), 7 + 255 + 255 + 14},
	} {
		if got := RawHeaderLen(tc.in); got != tc.want {
			t.Errorf("%s: RawHeaderLen = %d, want %d", name, got, tc.want)
		}
	}
	huge := frame(RawEnvelope, "", "", 0, 0)
	huge[3], huge[4], huge[5], huge[6] = 0xff, 0xff, 0xff, 0xff
	if got := RawHeaderLen(huge); got != 0 {
		t.Errorf("header length beyond the input: RawHeaderLen = %d, want 0", got)
	}
}
