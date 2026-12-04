package clusterwire

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type asyncFixture struct {
	handlerFunc
	start func(context.Context, []byte) (AsyncCommand, error)
}

func (h asyncFixture) CommandAsync(ctx context.Context, body []byte) (AsyncCommand, error) {
	return h.start(ctx, body)
}

func asyncConfig() Config {
	return Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(1), AllowInsecure: true, Timeout: 10 * time.Second}
}

// heldCommit accepts every command at once and holds its reply until released.
func heldCommit(prefix, output []byte) (asyncFixture, chan struct{}) {
	release := make(chan struct{})
	return asyncFixture{start: func(_ context.Context, body []byte) (AsyncCommand, error) {
		return AsyncCommand{Wait: func(ctx context.Context) ([]byte, []byte, error) {
			select {
			case <-release:
				return prefix, append(bytes.Clone(output), body[8:]...), nil
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}}, nil
	}}, release
}

func TestAsyncCommandAcceptsBeforeCommit(t *testing.T) {
	t.Parallel()
	handler, release := heldCommit([]byte{0, 0, 0, 0, 0, 0, 0, 0, 7}, []byte("result:"))
	client, address := startPeer(t, asyncConfig(), handler)
	wait, refusal, err := client.CommandForGroupAsync(context.Background(), address, 5, []byte("publish"))
	require.NoError(t, err, "accepted must arrive while the commit is still held")
	require.Nil(t, refusal)
	require.NotNil(t, wait)

	// The committed frame exists only once release closes: a wait that
	// returned before the commit could not carry it.
	close(release)
	frame, err := wait(context.Background())
	require.NoError(t, err)
	require.Equal(t, append([]byte{0, 0, 0, 0, 0, 0, 0, 0, 7}, "result:publish"...), frame)
}

func TestAsyncCommandCarriesGroupPrefix(t *testing.T) {
	t.Parallel()
	got := make(chan []byte, 1)
	client, address := startPeer(t, asyncConfig(), asyncFixture{start: func(_ context.Context, body []byte) (AsyncCommand, error) {
		got <- bytes.Clone(body)
		return AsyncCommand{Prefix: []byte{3}}, nil
	}})
	_, _, err := client.CommandForGroupAsync(context.Background(), address, 0x0102030405060708, []byte("cmd"))
	require.NoError(t, err)
	require.Equal(t, append([]byte{1, 2, 3, 4, 5, 6, 7, 8}, "cmd"...), <-got)
}

func TestAsyncCommandRefusalBeforeAcceptProposesNothing(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"prefix and output", "prefix only"} {
		t.Run(name, func(t *testing.T) {
			output := []byte("hint")
			if name == "prefix only" {
				output = nil
			}
			client, address := startPeer(t, asyncConfig(), asyncFixture{start: func(context.Context, []byte) (AsyncCommand, error) {
				return AsyncCommand{Prefix: []byte{1, 0, 0, 0, 0, 0, 0, 0, 2}, Output: output}, nil
			}})
			wait, refusal, err := client.CommandForGroupAsync(context.Background(), address, 1, []byte("x"))
			require.NoError(t, err)
			require.Nil(t, wait, "a refusal has no second phase")
			require.Equal(t, append([]byte{1, 0, 0, 0, 0, 0, 0, 0, 2}, output...), refusal)
		})
	}
}

func TestAsyncCommandDropAfterAcceptIsAnError(t *testing.T) {
	t.Parallel()
	t.Run("connection dropped", func(t *testing.T) {
		accepted := make(chan struct{})
		cfg := asyncConfig()
		server, err := NewServer(cfg, asyncFixture{start: func(context.Context, []byte) (AsyncCommand, error) {
			return AsyncCommand{Wait: func(ctx context.Context) ([]byte, []byte, error) {
				close(accepted)
				<-ctx.Done()
				return nil, nil, ctx.Err()
			}}, nil
		}})
		require.NoError(t, err)
		require.NoError(t, server.Start())
		client, err := NewClient(cfg)
		require.NoError(t, err)
		t.Cleanup(client.Close)
		wait, _, err := client.CommandForGroupAsync(context.Background(), server.Addr().String(), 1, []byte("x"))
		require.NoError(t, err)
		<-accepted
		require.NoError(t, server.server.Close(), "drop every connection, as a crashed leader would")
		_, err = wait(context.Background())
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrUnsent)
	})
	t.Run("wait fails on the leader", func(t *testing.T) {
		client, address := startPeer(t, asyncConfig(), asyncFixture{start: func(context.Context, []byte) (AsyncCommand, error) {
			return AsyncCommand{Wait: func(context.Context) ([]byte, []byte, error) {
				return nil, nil, errors.New("apply failed")
			}}, nil
		}})
		wait, _, err := client.CommandForGroupAsync(context.Background(), address, 1, []byte("x"))
		require.NoError(t, err)
		_, err = wait(context.Background())
		require.ErrorContains(t, err, "authentication", "a stream without its MAC must not read as a result")
	})
	t.Run("reply over the limit", func(t *testing.T) {
		cfg := asyncConfig()
		cfg.MaxBodyBytes = 64
		client, address := startPeer(t, cfg, asyncFixture{start: func(context.Context, []byte) (AsyncCommand, error) {
			return AsyncCommand{Wait: func(context.Context) ([]byte, []byte, error) {
				return []byte{0}, make([]byte, 64), nil
			}}, nil
		}})
		wait, _, err := client.CommandForGroupAsync(context.Background(), address, 1, []byte("x"))
		require.NoError(t, err)
		_, err = wait(context.Background())
		require.Error(t, err)
	})
}

func TestAsyncCommandStreamOutlivesTheSubmitContext(t *testing.T) {
	t.Parallel()
	handler, release := heldCommit([]byte{0}, []byte("done"))
	client, address := startPeer(t, asyncConfig(), handler)
	ctx, cancel := context.WithCancel(context.Background())
	wait, _, err := client.CommandForGroupAsync(ctx, address, 1, []byte("!"))
	require.NoError(t, err)
	cancel()
	close(release)
	frame, err := wait(context.Background())
	require.NoError(t, err, "cancelling the submit context after accept must not abort the stream")
	require.Equal(t, []byte("\x00done!"), frame)
}

func TestAsyncCommandWaitContextAbandonsTheStream(t *testing.T) {
	t.Parallel()
	handler, release := heldCommit([]byte{0}, nil)
	defer close(release)
	client, address := startPeer(t, asyncConfig(), handler)
	wait, _, err := client.CommandForGroupAsync(context.Background(), address, 1, []byte("x"))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = wait(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, again := wait(context.Background())
	require.ErrorIs(t, again, context.DeadlineExceeded, "wait is single use and repeats its outcome")
}

// lateBodyConn holds the transport's write loop in the write that puts marker
// on the wire, until resume closes. The peer has the bytes by then.
type lateBodyConn struct {
	net.Conn
	marker []byte
	resume <-chan struct{}
	closed func()
}

func (c *lateBodyConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if bytes.HasSuffix(p, c.marker) {
		<-c.resume
	}
	return n, err
}

func (c *lateBodyConn) Close() error {
	c.closed()
	return c.Conn.Close()
}

// net/http finishes a request's write only after reading the body once more
// past its ContentLength, and the peer may answer before that: by then
// CommandForGroupAsync has returned and closed the body. That late read must
// not cost the accepted command its reply stream.
func TestAsyncCommandStreamSurvivesTheTransportsLateBodyRead(t *testing.T) {
	t.Parallel()
	handler, held := heldCommit([]byte{0}, []byte("done"))
	release := sync.OnceFunc(func() { close(held) })
	defer release()
	client, address := startPeer(t, asyncConfig(), handler)
	marker := []byte("late-body-read")
	resumeWrites := make(chan struct{})
	resume := sync.OnceFunc(func() { close(resumeWrites) })
	defer resume()
	closed := make(chan struct{})
	transport := client.ordered.Transport.(*http.Transport)
	dial := transport.DialContext
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &lateBodyConn{Conn: conn, marker: marker, resume: resumeWrites, closed: sync.OnceFunc(func() { close(closed) })}, nil
	}

	// The write loop reports the request written, late body read included,
	// before it would close the connection over a failed write.
	wrote := make(chan error, 1)
	ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) { wrote <- info.Err },
	})
	wait, _, err := client.CommandForGroupAsync(ctx, address, 1, marker)
	require.NoError(t, err, "the peer accepts while the transport's write loop is held")
	resume()
	select {
	case err := <-wrote:
		require.NoError(t, err, "the late body read failed the request write, which closes the connection")
	case <-time.After(10 * time.Second):
		t.Fatal("the transport never finished writing the request")
	}
	select {
	case <-closed:
		t.Fatal("the transport closed an accepted command's connection after its late body read")
	default:
	}
	release()
	frame, err := wait(context.Background())
	require.NoError(t, err)
	require.Equal(t, append([]byte("\x00done"), marker...), frame)
}

func TestAsyncCommandCallerContextCancelBeforeAcceptIsUnsent(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	client, address := startPeer(t, asyncConfig(), asyncFixture{start: func(ctx context.Context, _ []byte) (AsyncCommand, error) {
		close(started)
		<-ctx.Done()
		return AsyncCommand{}, ctx.Err()
	}})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-started
		cancel()
	}()
	wait, _, err := client.CommandForGroupAsync(ctx, address, 1, []byte("x"))
	require.Nil(t, wait)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrUnsent, "the leader had the command, so the outcome is unknown")
}

func TestAsyncCommandUnsupportedPeerAnswers404(t *testing.T) {
	t.Parallel()
	for name, handler := range map[string]Handler{
		"no async handler": handlerFunc{},
		"handler declines": asyncFixture{start: func(context.Context, []byte) (AsyncCommand, error) { return AsyncCommand{}, ErrAsyncUnsupported }},
		"wrapped unsupported": asyncFixture{start: func(context.Context, []byte) (AsyncCommand, error) {
			return AsyncCommand{}, errors.Join(errors.New("x"), ErrAsyncUnsupported)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			client, address := startPeer(t, asyncConfig(), handler)
			wait, _, err := client.CommandForGroupAsync(context.Background(), address, 1, []byte("x"))
			require.Nil(t, wait)
			require.ErrorIs(t, err, ErrAsyncUnsupported)
		})
	}
}

func TestAsyncCommandHandlerFailureIsUncertain(t *testing.T) {
	t.Parallel()
	client, address := startPeer(t, asyncConfig(), asyncFixture{start: func(context.Context, []byte) (AsyncCommand, error) {
		return AsyncCommand{}, errors.New("boom")
	}})
	_, _, err := client.CommandForGroupAsync(context.Background(), address, 1, []byte("x"))
	require.ErrorContains(t, err, "HTTP status 503")
	require.NotErrorIs(t, err, ErrUnsent)
}

func TestAsyncCommandBusyServerIsUnsent(t *testing.T) {
	t.Parallel()
	cfg := asyncConfig()
	server, err := NewServer(cfg, asyncFixture{start: func(context.Context, []byte) (AsyncCommand, error) {
		return AsyncCommand{Prefix: []byte{0}}, nil
	}})
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	for range asyncStreams {
		require.True(t, server.asyncAdmission.reserve(1))
	}
	client, err := NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	_, _, err = client.CommandForGroupAsync(context.Background(), server.Addr().String(), 1, []byte("x"))
	require.ErrorIs(t, err, ErrUnsent, "admission refuses before the handler runs")
}

func TestAsyncCommandRejectsBadRequestsLocally(t *testing.T) {
	t.Parallel()
	cfg := asyncConfig()
	cfg.MaxBodyBytes = 16
	client, address := startPeer(t, cfg, handlerFunc{})
	_, _, err := client.CommandForGroupAsync(context.Background(), address, 1, make([]byte, 9))
	require.ErrorIs(t, err, ErrUnsent)
	require.ErrorIs(t, err, ErrTooLarge)
	_, _, err = client.CommandForGroupAsync(context.Background(), "not-an-address", 1, nil)
	require.ErrorIs(t, err, ErrUnsent)
	_, _, err = client.CommandForGroupAsync(context.Background(), "127.0.0.1:1", 1, nil)
	require.ErrorIs(t, err, ErrUnsent, "nothing listens, so nothing was sent")
}

func TestAsyncCommandRejectsWrongToken(t *testing.T) {
	t.Parallel()
	cfg := asyncConfig()
	_, address := startPeer(t, cfg, asyncFixture{start: func(context.Context, []byte) (AsyncCommand, error) {
		t.Error("an unauthenticated command reached the handler")
		return AsyncCommand{}, nil
	}})
	cfg.Token = token(2)
	other, err := NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(other.Close)
	_, _, err = other.CommandForGroupAsync(context.Background(), address, 1, []byte("x"))
	require.ErrorContains(t, err, "HTTP status 401")
}

func TestAsyncCommandOverTLSCarriesTrailerMAC(t *testing.T) {
	t.Parallel()
	donor := httptest.NewTLSServer(http.NotFoundHandler())
	defer donor.Close()
	roots := x509.NewCertPool()
	roots.AddCert(donor.Certificate())
	cfg := Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(1), Timeout: 10 * time.Second,
		TLS: &tls.Config{Certificates: donor.TLS.Certificates, RootCAs: roots}}
	handler, release := heldCommit([]byte{0}, []byte("tls:"))
	client, address := startPeer(t, cfg, handler)
	wait, _, err := client.CommandForGroupAsync(context.Background(), address, 1, []byte("x"))
	require.NoError(t, err)
	close(release)
	frame, err := wait(context.Background())
	require.NoError(t, err)
	require.Equal(t, []byte("\x00tls:x"), frame)
}

func TestAsyncCommandRejectsForgedResponse(t *testing.T) {
	t.Parallel()
	forger := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Trailer", headerMAC)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte{asyncRefused, 0, 0, 0, 0, 0, 0, 0, 0})
		w.Header().Set(headerMAC, "00")
	}))
	defer forger.Close()
	client, err := NewClient(Config{ClusterID: testCluster, Token: token(1), AllowInsecure: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	wait, refusal, err := client.CommandForGroupAsync(context.Background(), forger.Listener.Addr().String(), 1, []byte("x"))
	require.Nil(t, wait)
	require.Nil(t, refusal, "an unauthenticated refusal must not read as nothing proposed")
	require.ErrorContains(t, err, "authentication")
}

func TestAsyncCommandRejectsUnknownTag(t *testing.T) {
	t.Parallel()
	odd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write([]byte{9})
	}))
	defer odd.Close()
	client, err := NewClient(Config{ClusterID: testCluster, Token: token(1), AllowInsecure: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	_, _, err = client.CommandForGroupAsync(context.Background(), odd.Listener.Addr().String(), 1, []byte("x"))
	require.ErrorContains(t, err, "invalid streamed command tag")
}

func TestAsyncCommandShortStreamBeforeTagIsUncertain(t *testing.T) {
	t.Parallel()
	empty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer empty.Close()
	client, err := NewClient(Config{ClusterID: testCluster, Token: token(1), AllowInsecure: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	_, _, err = client.CommandForGroupAsync(context.Background(), empty.Listener.Addr().String(), 1, []byte("x"))
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrUnsent)
}

func TestAsyncCommandsPipelineOnOneClient(t *testing.T) {
	t.Parallel()
	handler, release := heldCommit([]byte{0}, nil)
	client, address := startPeer(t, asyncConfig(), handler)
	const window = 16
	waits := make([]func(context.Context) ([]byte, error), window)
	for i := range waits {
		var err error
		waits[i], _, err = client.CommandForGroupAsync(context.Background(), address, 1, []byte{byte(i)})
		require.NoError(t, err, "a window of accepted commands must not need a commit between them")
	}
	close(release)
	for i, wait := range waits {
		frame, err := wait(context.Background())
		require.NoError(t, err)
		require.Equal(t, []byte{0, byte(i)}, frame)
	}
}

func TestAsyncCommandOutlivesClientTimeout(t *testing.T) {
	t.Parallel()
	serverCfg := asyncConfig()
	serverCfg.Timeout = 10 * time.Second

	clientCfg := asyncConfig()
	clientCfg.Timeout = 100 * time.Millisecond

	t.Run("succeeds when waitCtx allows reply after client timeout", func(t *testing.T) {
		t.Parallel()
		handler, release := heldCommit([]byte{0}, []byte("slow:"))
		server, err := NewServer(serverCfg, handler)
		require.NoError(t, err)
		require.NoError(t, server.Start())
		t.Cleanup(func() { _ = server.Close(context.Background()) })

		client, err := NewClient(clientCfg)
		require.NoError(t, err)
		t.Cleanup(client.Close)

		wait, refusal, err := client.CommandForGroupAsync(context.Background(), server.Addr().String(), 1, []byte("ok"))
		require.NoError(t, err)
		require.Nil(t, refusal)
		require.NotNil(t, wait)

		// A command the same client sends to a peer that never answers ends at
		// the client timeout: the held wait has then outlived it.
		blackhole, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = blackhole.Close() })
		go func() {
			for {
				conn, err := blackhole.Accept()
				if err != nil {
					return
				}
				t.Cleanup(func() { _ = conn.Close() })
			}
		}()
		_, err = client.Command(context.Background(), blackhole.Addr().String(), []byte("never answered"))
		var timeout net.Error
		require.True(t, errors.As(err, &timeout) && timeout.Timeout(), "the command ended without the client timeout: %v", err)
		close(release)

		waitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		frame, err := wait(waitCtx)
		require.NoError(t, err)
		require.Equal(t, []byte("\x00slow:ok"), frame)
	})

	t.Run("fails when waitCtx expires before reply", func(t *testing.T) {
		t.Parallel()
		handler, release := heldCommit([]byte{0}, []byte("slow:"))
		defer close(release)
		server, err := NewServer(serverCfg, handler)
		require.NoError(t, err)
		require.NoError(t, server.Start())
		t.Cleanup(func() { _ = server.Close(context.Background()) })

		client, err := NewClient(clientCfg)
		require.NoError(t, err)
		t.Cleanup(client.Close)

		wait, _, err := client.CommandForGroupAsync(context.Background(), server.Addr().String(), 1, []byte("expired"))
		require.NoError(t, err)

		waitCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err = wait(waitCtx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}
