package clusterwire

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type waitReplyTestHandler struct {
	handlerFunc
	reply []byte
}

func (h waitReplyTestHandler) WaitCommand(context.Context, []byte) ([]byte, error) {
	return h.reply, nil
}

// A wait answers with an assignment page, which is far larger than the request
// that parked it. Only the request is held to the wait path's small limit.
func TestWaitReplyMayExceedTheWaitRequestLimit(t *testing.T) {
	cfg := Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(1), AllowInsecure: true}
	page := bytes.Repeat([]byte("page"), 256<<10) // 1 MiB
	server, err := NewServer(cfg, waitReplyTestHandler{reply: page})
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, server.Close(ctx))
	})
	client, err := NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	address := server.Addr().String()

	got, err := client.Wait(ctx, address, []byte("poll"))
	require.NoError(t, err)
	require.Equal(t, page, got)

	_, err = client.Wait(ctx, address, make([]byte, maxWaitBodyBytes+1))
	require.ErrorIs(t, err, ErrTooLarge, "the request limit is unchanged")
}
