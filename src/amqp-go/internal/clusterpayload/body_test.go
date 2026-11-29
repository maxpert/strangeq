package clusterpayload

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/stretchr/testify/require"
)

func makeTestEnvelope(kind byte, ex, rk string, propsLen int, bodySize uint64, body []byte) []byte {
	hdr := make([]byte, 7+len(ex)+len(rk)+propsLen)
	hdr[0] = kind
	hdr[1] = byte(len(ex))
	hdr[2] = byte(len(rk))
	binary.BigEndian.PutUint32(hdr[3:7], uint32(propsLen))
	copy(hdr[7:], ex)
	copy(hdr[7+len(ex):], rk)
	propsStart := 7 + len(ex) + len(rk)
	if propsLen >= 14 {
		binary.BigEndian.PutUint64(hdr[propsStart+4:propsStart+12], bodySize)
	}
	return append(hdr, body...)
}

func compressiblePayload(size int) []byte {
	return bytes.Repeat([]byte("strangeq-compressible-cluster-payload-"), size/38+1)[:size]
}

func incompressiblePayload(size int) []byte {
	out := make([]byte, size)
	x := uint64(0x9e3779b97f4a7c15)
	for i := range out {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		out[i] = byte(x)
	}
	return out
}

func TestPackBoundaries(t *testing.T) {
	require.Nil(t, Pack(compressiblePayload(minPackedBody-1)))
	require.Nil(t, Pack(compressiblePayload(maxPackedBody+1)))

	for _, size := range []int{minPackedBody, 64 << 10, maxPackedBody} {
		orig := compressiblePayload(size)
		packed := Pack(orig)
		require.NotNil(t, packed, "size %d", size)
		require.LessOrEqual(t, len(packed), size*3/4)

		got, err := Unpack(packed, uint64(size), PackedEnvelope)
		require.NoError(t, err)
		require.Equal(t, orig, got)
	}
}

func TestPackSmallBoundaries(t *testing.T) {
	for _, size := range []int{0, 1, minSmallPackedBody - 1} {
		packed, version := PackSmall(compressiblePayload(size))
		require.Nil(t, packed, "size %d", size)
		require.Equal(t, byte(RawEnvelope), version)
	}

	for _, size := range []int{minSmallPackedBody, 8 << 10, minPackedBody - 1} {
		orig := compressiblePayload(size)
		packed, version := PackSmall(orig)
		require.NotNil(t, packed, "size %d", size)
		require.Equal(t, byte(SmallPackedEnvelope), version)
		require.LessOrEqual(t, len(packed), size*3/4)

		got, err := Unpack(packed, uint64(size), SmallPackedEnvelope)
		require.NoError(t, err)
		require.Equal(t, orig, got)
	}

	orig := compressiblePayload(minPackedBody)
	packed, version := PackSmall(orig)
	require.NotNil(t, packed)
	require.Equal(t, byte(PackedEnvelope), version)

	oversize, version := PackSmall(compressiblePayload(maxPackedBody + 1))
	require.Nil(t, oversize)
	require.Equal(t, byte(PackedEnvelope), version)
}

func TestPackCompressionThreshold(t *testing.T) {
	require.Nil(t, Pack(incompressiblePayload(64<<10)))
	packed, version := PackSmall(incompressiblePayload(4 << 10))
	require.Nil(t, packed)
	require.Equal(t, byte(SmallPackedEnvelope), version)

	// Valid snappy stream whose compressed size exceeds the 75% threshold is rejected on unpack/validate.
	raw := incompressiblePayload(2 << 10)
	encoded := s2.EncodeSnappy(nil, raw)
	require.Greater(t, len(encoded), len(raw)*3/4)

	_, err := Unpack(encoded, uint64(len(raw)), SmallPackedEnvelope)
	require.ErrorIs(t, err, errPackedBody)

	env := makeTestEnvelope(SmallPackedEnvelope, "ex", "rk", 14, uint64(len(raw)), encoded)
	_, err = EnvelopeSize(env)
	require.ErrorIs(t, err, errPackedBody)
	_, err = ValidateEnvelope(env)
	require.ErrorIs(t, err, errPackedBody)
}

func TestUnpackIntoReuseAndValidation(t *testing.T) {
	orig := compressiblePayload(4 << 10)
	packed, version := PackSmall(orig)
	require.NotNil(t, packed)
	require.Equal(t, byte(SmallPackedEnvelope), version)

	// nil and undersized destinations allocate a fresh buffer.
	got, err := UnpackInto(nil, packed, uint64(len(orig)), version)
	require.NoError(t, err)
	require.Equal(t, orig, got)

	smallDst := make([]byte, 0, len(orig)-1)
	got, err = UnpackInto(smallDst, packed, uint64(len(orig)), version)
	require.NoError(t, err)
	require.Equal(t, orig, got)

	// Exact capacity destination reuses its backing array.
	exactDst := make([]byte, 0, len(orig))
	got, err = UnpackInto(exactDst, packed, uint64(len(orig)), version)
	require.NoError(t, err)
	require.Equal(t, orig, got)
	require.Same(t, &exactDst[:1][0], &got[0])

	// Oversized destination reuses its backing array without touching trailing sentinel bytes.
	overDst := make([]byte, len(orig)+8)
	overDst[len(orig)] = 0x5a
	got, err = UnpackInto(overDst[:0], packed, uint64(len(orig)), version)
	require.NoError(t, err)
	require.Equal(t, orig, got)
	require.Same(t, &overDst[0], &got[0])
	require.Equal(t, byte(0x5a), overDst[len(orig)])

	// Invalid version, size mismatch, cross-version bounds, and truncated inputs fail.
	_, err = UnpackInto(overDst[:0], packed, uint64(len(orig)), RawEnvelope)
	require.ErrorIs(t, err, errPackedBody)
	_, err = UnpackInto(overDst[:0], packed, uint64(len(orig)+1), version)
	require.ErrorIs(t, err, errPackedBody)
	_, err = UnpackInto(overDst[:0], packed, uint64(len(orig)), PackedEnvelope)
	require.ErrorIs(t, err, errPackedBody)
	_, err = UnpackInto(overDst[:0], packed[:len(packed)-1], uint64(len(orig)), version)
	require.Error(t, err)

	bigOrig := compressiblePayload(32 << 10)
	bigPacked := Pack(bigOrig)
	require.NotNil(t, bigPacked)
	_, err = UnpackInto(nil, bigPacked, uint64(len(bigOrig)), SmallPackedEnvelope)
	require.ErrorIs(t, err, errPackedBody)
}

func TestEnvelopeSizeAndValidateEnvelope(t *testing.T) {
	rawBody := []byte("hello-raw")
	rawEnv := makeTestEnvelope(RawEnvelope, "amq.direct", "orders", 14, uint64(len(rawBody)), rawBody)
	sz, err := EnvelopeSize(rawEnv)
	require.NoError(t, err)
	require.Equal(t, len(rawEnv), sz)
	vsz, err := ValidateEnvelope(rawEnv)
	require.NoError(t, err)
	require.Equal(t, sz, vsz)

	for _, tc := range []struct {
		name    string
		version byte
		size    int
	}{
		{"small-packed", SmallPackedEnvelope, 2 << 10},
		{"packed", PackedEnvelope, 48 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orig := compressiblePayload(tc.size)
			packed, gotVer := PackSmall(orig)
			require.Equal(t, tc.version, gotVer)
			require.NotNil(t, packed)
			env := makeTestEnvelope(tc.version, "ex", "rk", 20, uint64(len(orig)), packed)
			wantSize := len(env) - len(packed) + len(orig)

			gotSize, err := EnvelopeSize(env)
			require.NoError(t, err)
			require.Equal(t, wantSize, gotSize)

			gotValid, err := ValidateEnvelope(env)
			require.NoError(t, err)
			require.Equal(t, wantSize, gotValid)

			// Mismatched BodySize in content header.
			badSize := bytes.Clone(env)
			propsStart := 7 + int(badSize[1]) + int(badSize[2])
			binary.BigEndian.PutUint64(badSize[propsStart+4:propsStart+12], uint64(len(orig)+1))
			_, err = EnvelopeSize(badSize)
			require.ErrorIs(t, err, errPackedBody)
			_, err = ValidateEnvelope(badSize)
			require.ErrorIs(t, err, errPackedBody)

			// Corrupt compressed token after the varint length prefix: ValidateEnvelope must fail.
			badToken := bytes.Clone(env)
			badToken[len(badToken)-1] ^= 0xff
			badToken[len(badToken)-2] ^= 0xff
			// Replace tail with an invalid snappy tag (back-reference copy beyond start).
			headerLen := len(env) - len(packed)
			corrupt := bytes.Clone(packed)
			// Keep decoded len varint intact, overwrite first tag byte with invalid 4-byte copy offset.
			_, n := binary.Uvarint(corrupt)
			if n > 0 && n+4 < len(corrupt) {
				corrupt[n] = 0x03 // copy with 4-byte offset
				corrupt[n+1] = 0xff
				corrupt[n+2] = 0xff
				corrupt[n+3] = 0xff
				corrupt[n+4] = 0xff
				copy(badToken[headerLen:], corrupt)
				_, err = ValidateEnvelope(badToken)
				require.Error(t, err)
			}
		})
	}

	for name, bad := range map[string][]byte{
		"empty":          nil,
		"unknown":        {0, 0, 0, 0, 0, 0, 14},
		"borrowed":       {4, 0, 0, 0, 0, 0, 14},
		"short":          {PackedEnvelope, 0, 0, 0},
		"short props":    makeTestEnvelope(PackedEnvelope, "", "", 13, 4096, []byte{1, 2, 3}),
		"no body":        makeTestEnvelope(PackedEnvelope, "", "", 14, 4096, nil),
		"truncated body": makeTestEnvelope(SmallPackedEnvelope, "", "", 14, 2048, []byte{0x80}),
	} {
		_, err := EnvelopeSize(bad)
		require.ErrorIs(t, err, errPackedBody, name)
		_, err = ValidateEnvelope(bad)
		require.ErrorIs(t, err, errPackedBody, name)
	}
}

func FuzzPackUnpackEnvelope(f *testing.F) {
	smallBody := compressiblePayload(2 << 10)
	smallPacked, _ := PackSmall(smallBody)
	largeBody := compressiblePayload(36 << 10)
	largePacked := Pack(largeBody)

	f.Add([]byte(nil))
	f.Add(makeTestEnvelope(RawEnvelope, "ex", "rk", 14, 5, []byte("hello")))
	f.Add(makeTestEnvelope(SmallPackedEnvelope, "ex", "rk", 14, uint64(len(smallBody)), smallPacked))
	f.Add(makeTestEnvelope(PackedEnvelope, "ex", "rk", 20, uint64(len(largeBody)), largePacked))
	f.Add(smallBody)
	f.Add(largeBody)

	var scratch [maxPackedBody]byte

	f.Fuzz(func(t *testing.T, data []byte) {
		_ = RawHeaderLen(data)

		envSize, envErr := EnvelopeSize(data)
		valSize, valErr := ValidateEnvelope(data)
		if valErr == nil {
			require.NoError(t, envErr)
			require.Equal(t, envSize, valSize)
			if len(data) > 0 && IsPackedEnvelope(data[0]) {
				props := 7 + int(data[1]) + int(data[2])
				end := props + int(binary.BigEndian.Uint32(data[3:7]))
				expected := binary.BigEndian.Uint64(data[props+4 : props+12])

				unpacked, err := Unpack(data[end:], expected, data[0])
				require.NoError(t, err)
				require.Len(t, unpacked, int(expected))

				reused, err := UnpackInto(scratch[:0], data[end:], expected, data[0])
				require.NoError(t, err)
				require.Equal(t, unpacked, reused)
			}
		}

		if len(data) <= maxPackedBody {
			if packed, version := PackSmall(data); len(packed) != 0 {
				require.True(t, IsPackedEnvelope(version))
				got, err := Unpack(packed, uint64(len(data)), version)
				require.NoError(t, err)
				require.Equal(t, data, got)

				reused, err := UnpackInto(scratch[:0], packed, uint64(len(data)), version)
				require.NoError(t, err)
				require.Equal(t, data, reused)

				env := makeTestEnvelope(version, "ex", "rk", 14, uint64(len(data)), packed)
				sz, err := ValidateEnvelope(env)
				require.NoError(t, err)
				require.Equal(t, len(env)-len(packed)+len(data), sz)
			}
		}
	})
}
