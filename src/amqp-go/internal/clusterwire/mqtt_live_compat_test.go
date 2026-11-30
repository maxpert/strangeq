package clusterwire

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

type mqttLiveTransport func(*http.Request) (*http.Response, error)

func (send mqttLiveTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return send(request)
}

func TestMQTTLiveSharedFallsBackToPlainOnlyWhenOldRouteIsAbsent(t *testing.T) {
	client, err := NewClient(Config{ClusterID: testCluster, Token: token(1), AllowInsecure: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	sharedBody := []byte("shared-envelope")
	plainBody := []byte("plain-publication")
	reply := []byte{0, 0, 0, 2}
	var paths []string
	client.rpc.Transport = mqttLiveTransport(func(req *http.Request) (*http.Response, error) {
		paths = append(paths, req.URL.Path)
		require.NotEmpty(t, req.Header.Get(headerMAC), "both compatibility probes remain authenticated")
		body, readErr := io.ReadAll(req.Body)
		require.NoError(t, readErr)
		if req.URL.Path == mqttLiveSharedPath {
			require.Equal(t, sharedBody, body)
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(bytes.NewReader([]byte("404 page not found\n"))),
				Request:    req,
			}, nil
		}
		require.Equal(t, mqttLivePath, req.URL.Path)
		require.Equal(t, plainBody, body)
		headers := http.Header{}
		authCreds := credentials{timestamp: req.Header.Get(headerTime), nonce: req.Header.Get(headerNonce)}
		client.auth.signResponse(headers, mqttLivePath, authCreds, nil, reply)
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        headers,
			Body:          io.NopCloser(bytes.NewReader(reply)),
			ContentLength: int64(len(reply)),
			Request:       req,
		}, nil
	})

	got, err := client.MQTTLiveShared(context.Background(), "127.0.0.1:8817", sharedBody, plainBody)
	require.NoError(t, err)
	require.Equal(t, reply, got)
	require.Equal(t, []string{mqttLiveSharedPath, mqttLivePath}, paths)
}

func TestMQTTLiveSharedDoesNotRetryAmbiguousPeerFailure(t *testing.T) {
	client, err := NewClient(Config{ClusterID: testCluster, Token: token(1), AllowInsecure: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	var paths []string
	client.rpc.Transport = mqttLiveTransport(func(req *http.Request) (*http.Response, error) {
		paths = append(paths, req.URL.Path)
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Body:       io.NopCloser(bytes.NewReader([]byte("uncertain\n"))),
			Request:    req,
		}, nil
	})

	_, err = client.MQTTLiveShared(context.Background(), "127.0.0.1:8817", []byte("shared"), []byte("plain"))
	require.Error(t, err)
	require.Equal(t, []string{mqttLiveSharedPath}, paths)
}
