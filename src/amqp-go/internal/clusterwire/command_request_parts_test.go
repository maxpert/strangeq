package clusterwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

type commandPartsTransport func(*http.Request) (*http.Response, error)

func (send commandPartsTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return send(request)
}

// fixtureGroupCommand sends body for group to a fixed peer address the test's
// transport answers.
func fixtureGroupCommand(client *Client, ctx context.Context, group uint64, body []byte) ([]byte, error) {
	return client.CommandForGroup(ctx, "127.0.0.1:8817", group, body)
}

func TestPeerGroupCommandDoesNotAllocateAJoinedRequestBody(t *testing.T) {
	const group = uint64(41)
	client, err := NewClient(Config{ClusterID: testCluster, Token: token(1), AllowInsecure: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	body := bytes.Repeat([]byte{7, 8, 9, 0}, 16<<10)
	wire := append(binary.BigEndian.AppendUint64(nil, group), body...)
	wantDigest := bodyDigest(wire)
	probe := false
	client.rpc.Transport = commandPartsTransport(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		if probe {
			// Change the caller's last byte before the body is read: a request
			// that reads the caller's payload in place sends the new byte, a
			// joined copy made before the round trip still holds the old one.
			body[len(body)-1] ^= 0xff
			wire[len(wire)-1] ^= 0xff
		}
		got, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		require.EqualValues(t, len(wire), req.ContentLength)
		require.True(t, bytes.Equal(wire, got), "the request must carry the group and the caller's command bytes as they are when sent")
		if !probe {
			require.Equal(t, wantDigest, req.Header.Get(headerDigest))
		}
		headers := http.Header{}
		auth := credentials{timestamp: req.Header.Get(headerTime), nonce: req.Header.Get(headerNonce)}
		client.auth.signResponse(headers, commandPath, auth, nil, nil)
		return &http.Response{StatusCode: http.StatusOK, Header: headers, Body: http.NoBody, Request: req}, nil
	})
	_, err = fixtureGroupCommand(client, t.Context(), group, body)
	require.NoError(t, err)
	probe = true
	_, err = fixtureGroupCommand(client, t.Context(), group, body)
	require.NoError(t, err, "peer routing must send the caller's payload without a concatenated copy")
}

func TestPeerGroupCommandReleasesCallerBodyWhenCanceled(t *testing.T) {
	client, err := NewClient(Config{ClusterID: testCluster, Token: token(1), AllowInsecure: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var requestBody io.ReadCloser
	client.rpc.Transport = commandPartsTransport(func(req *http.Request) (*http.Response, error) {
		requestBody = req.Body
		cancel()
		return nil, context.Canceled
	})
	body := bytes.Repeat([]byte{0x44}, 64<<10)
	_, err = fixtureGroupCommand(client, ctx, 41, body)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, requestBody)
	defer requestBody.Close()
	// RoundTripper may close a canceled request asynchronously. The caller
	// may reuse its buffer as soon as CommandForGroup returns.
	clear(body)
	n, err := requestBody.Read(make([]byte, 16))
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.Zero(t, n, "a retained transport body may not read bytes after the method returns")
}

// net/http reads a request body once more after its ContentLength, to check
// that nothing is left, and the request's caller may return and close the body
// before the transport's write loop gets there. A body read to its end lends
// nothing any more, so that late read must see io.EOF: an error there makes the
// transport close the connection under the reply still streaming on it.
func TestCommandBodyReadToItsEndStaysAtEOFAfterClose(t *testing.T) {
	body := newCommandBody([]byte{1, 2, 3, 4, 5, 6, 7, 8}, []byte("x"))
	got, err := io.ReadAll(io.LimitReader(body, 9))
	require.NoError(t, err)
	require.Equal(t, []byte{1, 2, 3, 4, 5, 6, 7, 8, 'x'}, got)
	require.NoError(t, body.Close())
	n, err := body.Read(make([]byte, 16))
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
}
