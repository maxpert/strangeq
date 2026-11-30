package mqtt

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHTTPServerImmediateShutdownClosesListener(t *testing.T) {
	server := NewHTTPServer(HTTPConfig{Address: "127.0.0.1:0"})
	require.NoError(t, server.Start())
	address := server.Addr().String()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, server.Shutdown(ctx))
	conn, err := net.DialTimeout("tcp", address, 100*time.Millisecond)
	if err == nil {
		_ = conn.Close()
	}
	require.Error(t, err)
}
