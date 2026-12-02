package mqtt_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/internal/clusterauth"
	"github.com/maxpert/amqp-go/mqtt"
)

type benchSubmitter struct{ m *clusterauth.Machine }

func (b benchSubmitter) Submit(_ context.Context, cmd []byte) ([]byte, error) {
	return b.m.Apply(cmd), nil
}

// benchAuthenticator provisions one publisher through the same path the
// management API uses (UpsertUser), so the stored hash is whatever a newly
// created user gets by default.
func benchAuthenticator(b *testing.B) *auth.RaftAuthenticator {
	b.Helper()
	m := clusterauth.NewMachine(nil)
	ra := auth.NewRaftAuthenticator(m, benchSubmitter{m})
	acls := []clusterauth.TopicACL{{Action: "all", Permission: "allow", Topic: "bench/#"}}
	if err := ra.UpsertUser(context.Background(), "bench", "benchpw", nil, nil, false, nil, acls, false); err != nil {
		b.Fatal(err)
	}
	return ra
}

var publishBody = []byte(`{"topic":"bench/t","payload":"hello","qos":0}`)

// BenchmarkHTTPPublishAuthenticate is one authenticated POST /publish served
// in process: Basic auth, ACL check and a publish with no subscribers.
func BenchmarkHTTPPublishAuthenticate(b *testing.B) {
	srv := mqtt.NewHTTPServer(mqtt.HTTPConfig{Server: mqtt.NewServer(mqtt.Config{}), Authenticator: benchAuthenticator(b)})
	h := srv.Handler()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/publish", bytes.NewReader(publishBody))
		req.SetBasicAuth("bench", "benchpw")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
	}
}

// BenchmarkHTTPPublishEndToEnd drives POST /publish over loopback TCP against
// an embedded listener from GOMAXPROCS keep-alive clients and reports msg/s.
func BenchmarkHTTPPublishEndToEnd(b *testing.B) {
	srv := mqtt.NewHTTPServer(mqtt.HTTPConfig{
		Address:       "127.0.0.1:0",
		Server:        mqtt.NewServer(mqtt.Config{}),
		Authenticator: benchAuthenticator(b),
	})
	if err := srv.Start(); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	url := "http://" + srv.Addr().String() + "/publish"
	tr := &http.Transport{MaxIdleConnsPerHost: 256}
	b.Cleanup(tr.CloseIdleConnections)
	client := &http.Client{Transport: tr}

	b.ResetTimer()
	start := time.Now()
	b.RunParallel(func(pb *testing.PB) {
		var sink [512]byte
		for pb.Next() {
			req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(publishBody))
			req.SetBasicAuth("bench", "benchpw")
			resp, err := client.Do(req)
			if err != nil {
				b.Error(err)
				return
			}
			for {
				if _, err := resp.Body.Read(sink[:]); err != nil {
					break
				}
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				b.Errorf("status %d", resp.StatusCode)
				return
			}
		}
	})
	b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "msg/s")
}
