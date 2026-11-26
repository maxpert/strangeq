package clusterwire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// MaxSnapshotChunkData bounds the Data of one snapshot chunk.
	MaxSnapshotChunkData = 4 << 20
	maxSnapshotBodyBytes = MaxSnapshotChunkData + 128
	snapshotHeaderBytes  = 6*8 + 4 + 4
)

var (
	castagnoli       = crc32.MakeTable(crc32.Castagnoli)
	errSnapshotChunk = errors.New("invalid snapshot chunk")
)

type SnapshotChunk struct {
	Group, From, Index, Term uint64
	Checksum                 uint32
	Offset, Total            uint64
	Data                     []byte // At most MaxSnapshotChunkData bytes.
}

type snapshotChunkHandler interface {
	SnapshotChunk(context.Context, SnapshotChunk) (next uint64, err error)
}

// The body is the six uint64 fields, Checksum, crc32c(Data), then Data.
func encodeSnapshotChunk(chunk SnapshotChunk) ([]byte, error) {
	if len(chunk.Data) > MaxSnapshotChunkData {
		return nil, ErrTooLarge
	}
	out := make([]byte, 0, snapshotHeaderBytes+len(chunk.Data))
	for _, v := range []uint64{chunk.Group, chunk.From, chunk.Index, chunk.Term, chunk.Offset, chunk.Total} {
		out = binary.BigEndian.AppendUint64(out, v)
	}
	out = binary.BigEndian.AppendUint32(out, chunk.Checksum)
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(chunk.Data, castagnoli))
	return append(out, chunk.Data...), nil
}

func decodeSnapshotChunk(body []byte) (SnapshotChunk, error) {
	if len(body) < snapshotHeaderBytes || len(body)-snapshotHeaderBytes > MaxSnapshotChunkData {
		return SnapshotChunk{}, errSnapshotChunk
	}
	var chunk SnapshotChunk
	for _, v := range []*uint64{&chunk.Group, &chunk.From, &chunk.Index, &chunk.Term, &chunk.Offset, &chunk.Total} {
		*v = binary.BigEndian.Uint64(body)
		body = body[8:]
	}
	if chunk.Offset > chunk.Total || uint64(len(body)-8) > chunk.Total-chunk.Offset {
		return SnapshotChunk{}, errSnapshotChunk
	}
	chunk.Checksum = binary.BigEndian.Uint32(body)
	crc := binary.BigEndian.Uint32(body[4:])
	chunk.Data = body[8:]
	if crc32.Checksum(chunk.Data, castagnoli) != crc {
		return SnapshotChunk{}, errSnapshotChunk
	}
	return chunk, nil
}

// SnapshotChunk sends one chunk and returns the next offset the receiver wants.
func (c *Client) SnapshotChunk(ctx context.Context, address string, chunk SnapshotChunk) (uint64, error) {
	body, err := encodeSnapshotChunk(chunk)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrUnsent, err)
	}
	reply, err := c.request(ctx, c.snapshot, address, snapshotPath, body)
	if err != nil {
		return 0, err
	}
	if len(reply) != 8 {
		return 0, errors.New("invalid snapshot chunk reply")
	}
	return binary.BigEndian.Uint64(reply), nil
}
