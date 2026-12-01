package management

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/server"
)

func idleManagementFixture(tb testing.TB, enableManagement bool) (brokerServer *server.Server, managementServer *Server) {
	tb.Helper()
	cfg := config.DefaultConfig()
	cfg.Storage.Path = tb.TempDir()
	cfg.Server.LogLevel = "silent"
	cfg.Cluster.Shards = 1
	cfg.Management.Enabled = true
	cfg.Management.Authentication = config.ManagementAuthenticationNone
	cfg.Management.Address = "127.0.0.1"
	cfg.Management.RateLimits.Publish = 1
	cfg.Management.RateLimits.Get = 1

	srv, err := server.NewServerBuilder().WithConfig(cfg).WithZapLogger("silent").Build()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			tb.Error(err)
		}
	})
	if _, err := srv.Broker.DeclareQueue("idle-management", false, false, false, nil); err != nil {
		tb.Fatal(err)
	}

	// Keep the broker configuration identical in both benchmark modes.
	managementCfg := *cfg
	managementCfg.Management.Enabled = enableManagement
	mgmt, err := New(Options{Server: srv, Config: &managementCfg})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := mgmt.Close(); err != nil {
			tb.Error(err)
		}
	})
	return srv, mgmt
}

func idleManagementRoundTrip(srv *server.Server, body []byte) ([]byte, error) {
	const queue = "idle-management"
	if err := srv.Broker.PublishMessage("", queue, &protocol.Message{RoutingKey: queue, Body: body}); err != nil {
		return nil, err
	}
	got, tag, _, err := srv.Broker.GetMessageForGet(queue, false)
	if err != nil {
		return nil, err
	}
	if got == nil {
		return nil, errors.New("get returned an empty queue after publish")
	}
	return got.Body, srv.Broker.AcknowledgeGetDelivery(tag)
}

func TestIdleManagementDoesNotInterceptBrokerMessages(t *testing.T) {
	srv, mgmt := idleManagementFixture(t, true)
	for i := byte(0); i < 3; i++ {
		body := []byte{i}
		got, err := idleManagementRoundTrip(srv, body)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, body) {
			t.Fatalf("broker returned %v, want %v", got, body)
		}
	}
	if mgmt.Addr() != nil {
		t.Fatal("constructing management unexpectedly started a listener")
	}
	for _, limiter := range []*counterWindow{mgmt.publishLimit, mgmt.getLimit} {
		limiter.mu.Lock()
		keys := len(limiter.entries)
		limiter.mu.Unlock()
		if keys != 0 {
			t.Fatalf("broker traffic reached a management rate limiter: %d keys", keys)
		}
	}
}

func BenchmarkBrokerRoundTripWithIdleManagement(b *testing.B) {
	for _, mode := range []struct {
		name    string
		enabled bool
	}{{"enabled", true}, {"disabled", false}} {
		b.Run(mode.name, func(b *testing.B) {
			srv, _ := idleManagementFixture(b, mode.enabled)
			body := make([]byte, 256)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := idleManagementRoundTrip(srv, body); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
