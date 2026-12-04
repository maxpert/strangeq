package clusterwire

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type chunkHandler struct {
	handlerFunc
	got  chan SnapshotChunk
	next uint64
	err  error
}

func (h *chunkHandler) SnapshotChunk(_ context.Context, chunk SnapshotChunk) (uint64, error) {
	chunk.Data = bytes.Clone(chunk.Data)
	h.got <- chunk
	return h.next, h.err
}

func snapshotConfig() Config {
	return Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(7), AllowInsecure: true}
}

func sampleChunk(size int) SnapshotChunk {
	return SnapshotChunk{Group: 3, From: 1, Index: 99, Term: 5, Checksum: 0xdeadbeef, Offset: 10,
		Total: 1 << 30, Data: bytes.Repeat([]byte{0xab}, size)}
}

func TestSnapshotChunkRoundTrip(t *testing.T) {
	t.Parallel()
	handler := &chunkHandler{got: make(chan SnapshotChunk, 1), next: 4242}
	client, address := startPeer(t, snapshotConfig(), handler)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	want := sampleChunk(MaxSnapshotChunkData)
	next, err := client.SnapshotChunk(ctx, address, want)
	require.NoError(t, err)
	require.Equal(t, uint64(4242), next)
	require.Equal(t, want, <-handler.got)

	empty := sampleChunk(0)
	_, err = client.SnapshotChunk(ctx, address, empty)
	require.NoError(t, err)
	require.Empty(t, (<-handler.got).Data)
}

func TestSnapshotChunkCRCRejected(t *testing.T) {
	t.Parallel()
	handler := &chunkHandler{got: make(chan SnapshotChunk, 1)}
	cfg := snapshotConfig()
	server, err := NewServer(cfg, handler)
	require.NoError(t, err)
	body, err := encodeSnapshotChunk(sampleChunk(64))
	require.NoError(t, err)
	body[len(body)-1] ^= 1
	_, err = decodeSnapshotChunk(body)
	require.Error(t, err)

	// A correctly signed request whose Data was corrupted after the CRC is a 400.
	require.NoError(t, server.Start())
	t.Cleanup(func() { require.NoError(t, server.Close(context.Background())) })
	client, err := NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	req, err := http.NewRequest(http.MethodPost, (&url.URL{Scheme: "http", Host: server.Addr().String(), Path: snapshotPath}).String(), bytes.NewReader(body))
	require.NoError(t, err)
	_, err = client.auth.signRequest(req, body)
	require.NoError(t, err)
	response, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = response.Body.Close()
	require.Equal(t, http.StatusBadRequest, response.StatusCode)
	require.Empty(t, handler.got)
}

func TestSnapshotChunkOversizeRejected(t *testing.T) {
	t.Parallel()
	handler := &chunkHandler{got: make(chan SnapshotChunk, 1)}
	client, address := startPeer(t, snapshotConfig(), handler)
	_, err := client.SnapshotChunk(context.Background(), address, sampleChunk(MaxSnapshotChunkData+1))
	require.ErrorIs(t, err, ErrUnsent)
	require.ErrorIs(t, err, ErrTooLarge)

	_, err = decodeSnapshotChunk(make([]byte, snapshotHeaderBytes+MaxSnapshotChunkData+1))
	require.Error(t, err)
	_, err = decodeSnapshotChunk(make([]byte, snapshotHeaderBytes-1))
	require.Error(t, err)
	require.Empty(t, handler.got)
}

func TestSnapshotChunkUnsupportedHandler(t *testing.T) {
	t.Parallel()
	client, address := startPeer(t, snapshotConfig(), handlerFunc{})
	_, err := client.SnapshotChunk(context.Background(), address, sampleChunk(8))
	require.ErrorContains(t, err, "HTTP status 501")
}

func TestSnapshotChunkRetryAccepted(t *testing.T) {
	t.Parallel()
	handler := &chunkHandler{got: make(chan SnapshotChunk, 2), next: 7, err: errors.New("transient")}
	client, address := startPeer(t, snapshotConfig(), handler)
	chunk := sampleChunk(128)
	_, err := client.SnapshotChunk(context.Background(), address, chunk)
	require.ErrorContains(t, err, "HTTP status 503")
	handler.err = nil
	next, err := client.SnapshotChunk(context.Background(), address, chunk)
	require.NoError(t, err)
	require.Equal(t, uint64(7), next)
	require.Equal(t, chunk, <-handler.got)
	require.Equal(t, chunk, <-handler.got)
}

func TestSnapshotChunkOutsideTotalRejected(t *testing.T) {
	t.Parallel()
	for name, mutate := range map[string]func(*SnapshotChunk){
		"offset past total": func(c *SnapshotChunk) { c.Offset, c.Total = 101, 100 },
		"data past total":   func(c *SnapshotChunk) { c.Offset, c.Total = 90, 100 },
		"huge offset":       func(c *SnapshotChunk) { c.Offset, c.Total = ^uint64(0), 100 },
	} {
		chunk := sampleChunk(16)
		mutate(&chunk)
		body, err := encodeSnapshotChunk(chunk)
		require.NoError(t, err, name)
		_, err = decodeSnapshotChunk(body)
		require.ErrorIs(t, err, errSnapshotChunk, name)
	}
	chunk := sampleChunk(16)
	chunk.Offset, chunk.Total = 84, 100
	body, err := encodeSnapshotChunk(chunk)
	require.NoError(t, err)
	_, err = decodeSnapshotChunk(body)
	require.NoError(t, err, "a chunk ending exactly at total is valid")
}
