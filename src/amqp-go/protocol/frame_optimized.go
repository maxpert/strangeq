package protocol

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/maxpert/amqp-go/internal/bufpool"
	"github.com/maxpert/amqp-go/internal/stagetrace"
)

// Optimized frame operations for high-performance use cases.
//
// This file provides memory-optimized versions of frame operations that reduce
// allocations through buffer pooling and slice reuse. These functions are designed
// for hot paths where allocation overhead is critical.
//
// Performance improvements over standard operations:
//   - ReadFrameOptimized: 25% fewer allocations (4 → 3)
//   - MarshalBinaryOptimized: Precise pre-allocation
//   - UnmarshalBinaryOptimized: Payload slice reuse
//
// Note: WriteFrame (in frame.go) uses buffer pooling by default for optimal performance.
//
// Use these functions in high-throughput scenarios where every allocation matters.
// For typical use cases, the standard frame operations are sufficient.

const MaxInboundFrameSize = 128 * 1024 * 1024

// bodyPayloads holds retired payloads of large body frames: 32 KiB up to the
// default 128 KiB frame-max, in 8 KiB granules (the page size the Go heap
// already rounds such allocations to, so a body that is never released costs
// what a plain allocation would), at most 8 MiB retired.
var bodyPayloads = bufpool.New(32<<10, 8<<10, 16, 8<<20)

// ReleaseBody retires a pooled frame payload (Frame.PooledPayload) once its
// last reader has finished. The caller must hold the only reference to it.
func ReleaseBody(body []byte) { bodyPayloads.Put(body) }

// checkFrameSize rejects a frame whose total wire size exceeds maxSize.
// maxSize == 0 means "no negotiated limit" and applies MaxInboundFrameSize:
// the reader never allocates an unbounded payload. uint64 math: size+8 can
// overflow uint32.
func checkFrameSize(payloadSize, maxSize uint32) error {
	if maxSize == 0 {
		maxSize = MaxInboundFrameSize
	}
	if uint64(payloadSize)+FrameOverhead > uint64(maxSize) {
		return fmt.Errorf("%w: %d-byte frame (payload %d + %d overhead) exceeds max %d",
			ErrFrameTooLarge, uint64(payloadSize)+FrameOverhead, payloadSize, FrameOverhead, maxSize)
	}
	return nil
}

// ReadFrameOptimizedWithLimit reads one frame, rejecting it (ErrFrameTooLarge)
// when its total wire size exceeds maxSize. maxSize is the negotiated
// frame-max, which counts the 7-byte header and the frame-end octet; a zero
// maxSize applies the MaxInboundFrameSize hard cap.
func ReadFrameOptimizedWithLimit(reader io.Reader, maxSize uint32) (*Frame, error) {
	headerPtr := getFrameHeader()
	header := *headerPtr
	defer putFrameHeader(headerPtr)

	_, err := io.ReadFull(reader, header)
	if err != nil {
		return nil, err
	}

	frameType := header[0]
	channel := binary.BigEndian.Uint16(header[1:3])
	size := binary.BigEndian.Uint32(header[3:7])

	if err := checkFrameSize(size, maxSize); err != nil {
		return nil, err
	}

	// The payload is allocated at exactly its size, and the frame-end octet is
	// read separately. A single-frame body is donated to the stored message
	// (processBodyFrame), so this backing array is what the hot cache, the WAL
	// hand-off and the publish lease keep alive for the life of the message.
	// Reading the end octet into the same allocation (size+1) pushes a body
	// whose size sits on a Go size-class or page boundary into the next class:
	// a 1 KiB body costs 1,152 B and a 64 KiB body 73,728 B (one extra 8 KiB
	// page), +12.5 % of every in-flight body. See
	// frame_payload_sizeclass_test.go.
	//
	// The end octet is read through readFrameEnd, which uses the reader's
	// io.ByteReader fast path. The production connection reader is a
	// *bufio.Reader (created in protocol/structures.go, 64 KiB by default), and at
	// the moment the end octet is read the buffer is non-empty because the
	// preceding 7-byte header read always fills it, so ReadByte is served from
	// the buffer and does not issue a read syscall. That is asserted by
	// TestReadFrameOptimized_EndOctetIsBufferServed. For the
	// 64 KiB shape, 64 frames cost 65 underlying reads either way (1
	// fill/frame, because the frame is larger than the 64 KiB buffer, so a refill
	// is owed regardless).
	//
	// A large body frame takes its payload from bodyPayloads (see ReleaseBody);
	// ReadFull writes every byte of it.
	var payload []byte
	if frameType == FrameBody {
		payload = bodyPayloads.Get(int(size))
	}
	pooled := payload != nil
	if pooled {
		payload = payload[:size]
	} else {
		payload = make([]byte, size)
	}
	if size > 0 {
		if _, err = io.ReadFull(reader, payload); err != nil {
			return nil, err
		}
	}
	end, err := readFrameEnd(reader, header[:1], size)
	if err != nil {
		return nil, err
	}
	if end != FrameEnd {
		return nil, fmt.Errorf("invalid frame end-byte: expected 0x%02X, got 0x%02X", FrameEnd, end)
	}

	frame := GetFrame()
	frame.Type = frameType
	frame.Channel = channel
	frame.Size = size
	frame.Payload = payload
	frame.PooledPayload = pooled
	frame.ReadAt = stagetrace.Clock()
	return frame, nil
}

// readFrameEnd reads the one-octet frame-end marker that follows a payload of
// payloadSize bytes. scratch is a one-byte buffer the caller owns (the pooled
// frame header, already parsed), so the read allocates nothing; a buffered
// reader (the production connection's *bufio.Reader) serves it from its buffer
// via the io.ByteReader fast path, without a read syscall.
//
// An EOF here means the payload arrived but its frame-end octet did not: for
// a non-empty payload that is a truncated frame, and it is reported as
// io.ErrUnexpectedEOF exactly as a single size+1 read reports it.
func readFrameEnd(reader io.Reader, scratch []byte, payloadSize uint32) (byte, error) {
	if br, ok := reader.(io.ByteReader); ok {
		b, err := br.ReadByte()
		if err == io.EOF && payloadSize > 0 {
			err = io.ErrUnexpectedEOF
		}
		return b, err
	}
	if _, err := io.ReadFull(reader, scratch[:1]); err != nil {
		if err == io.EOF && payloadSize > 0 {
			err = io.ErrUnexpectedEOF
		}
		return 0, err
	}
	return scratch[0], nil
}

func ReadFrameOptimized(reader io.Reader) (*Frame, error) {
	return ReadFrameOptimizedWithLimit(reader, MaxInboundFrameSize)
}

// frameEndSlice is a shared, read-only one-octet slice holding the AMQP
// frame-end marker (0xCE). The vectored delivery path emits it as its own
// iovec after each zero-copy body chunk, so a body never has to be copied into
// a contiguous buffer merely to append its trailing 0xCE. It must never be
// written through: writev only reads iovecs, so aliasing this single backing
// array across every frame and every connection is safe.
var frameEndSlice = []byte{FrameEnd}

// FrameEndSlice returns the shared read-only frame-end octet ([]byte{0xCE}) for
// vectored (net.Buffers) writers. The returned slice must not be modified.
func FrameEndSlice() []byte {
	return frameEndSlice
}

// AppendFrame appends a complete AMQP frame (type + channel + size + payload
// + end marker) directly into buf, avoiding *Frame allocation. This is the
// zero-alloc frame writer for hot paths.
func AppendFrame(buf []byte, frameType byte, channel uint16, payload []byte) []byte {
	buf = append(buf, frameType)
	buf = binary.BigEndian.AppendUint16(buf, channel)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(payload)))
	buf = append(buf, payload...)
	buf = append(buf, FrameEnd)
	return buf
}

// BeginFrame appends a frame's type, channel and a size to be filled in, so
// its payload can be appended to buf in place rather than built separately
// and copied. It returns where the payload starts; EndFrame closes the frame.
func BeginFrame(buf []byte, frameType byte, channel uint16) (frame []byte, start int) {
	buf = append(buf, frameType)
	buf = binary.BigEndian.AppendUint16(buf, channel)
	buf = append(buf, 0, 0, 0, 0)
	return buf, len(buf)
}

// EndFrame fills in the size of the payload appended since BeginFrame
// returned start and appends the frame end.
func EndFrame(buf []byte, start int) []byte {
	binary.BigEndian.PutUint32(buf[start-4:start], uint32(len(buf)-start)) //nolint:gosec // a payload is within the uint32 frame max
	return append(buf, FrameEnd)
}

// MarshalBinaryOptimized encodes a frame with pre-allocation.
// Calculates the exact frame size upfront and allocates once, avoiding slice growth.
// This is more efficient than the standard MarshalBinary for repeated operations.
func (f *Frame) MarshalBinaryOptimized() ([]byte, error) {
	payloadLen := len(f.Payload)
	frameSize := 8 + payloadLen // type(1) + channel(2) + size(4) + payload + end(1)

	// Pre-allocate exact size needed
	data := make([]byte, frameSize)

	data[0] = f.Type
	binary.BigEndian.PutUint16(data[1:3], f.Channel)
	binary.BigEndian.PutUint32(data[3:7], uint32(payloadLen))
	copy(data[7:7+payloadLen], f.Payload)
	data[7+payloadLen] = FrameEnd

	return data, nil
}

// UnmarshalBinaryOptimized decodes with reduced allocations.
// Reuses the existing payload slice when possible, avoiding new allocations
// if the frame's payload capacity is sufficient for the incoming data.
func (f *Frame) UnmarshalBinaryOptimized(data []byte) error {
	if len(data) < 8 {
		return fmt.Errorf("frame too short: need at least 8 bytes, got %d", len(data))
	}

	f.Type = data[0]
	f.Channel = binary.BigEndian.Uint16(data[1:3])
	payloadSize := binary.BigEndian.Uint32(data[3:7])

	expectedLen := int(7 + payloadSize + 1)
	if len(data) != expectedLen {
		return fmt.Errorf("frame size mismatch: expected %d bytes but got %d", expectedLen, len(data))
	}

	f.Size = payloadSize

	// Reuse existing payload slice if large enough
	if cap(f.Payload) >= int(payloadSize) {
		f.Payload = f.Payload[:payloadSize]
	} else {
		f.Payload = make([]byte, payloadSize)
	}
	copy(f.Payload, data[7:7+payloadSize])

	// Verify end-byte
	if data[7+payloadSize] != FrameEnd {
		return fmt.Errorf("invalid frame end-byte: expected 0x%02X, got 0x%02X", FrameEnd, data[7+payloadSize])
	}

	return nil
}
