package server

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/protocol"
)

func newProcessCompleteMessageBenchServer(b *testing.B) *Server {
	b.Helper()
	cfg := config.DefaultConfig()
	cfg.Storage.Path = b.TempDir()

	srv, err := NewServerBuilder().WithConfig(cfg).WithZapLogger("silent").Build()
	if err != nil {
		b.Fatalf("failed to build server: %v", err)
	}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return srv
}

// BenchmarkProcessCompleteMessage drives server.processCompleteMessage
// directly, the frame-processing layer a publish actually goes through,
// one level above broker.PublishMessage.
// broker/bench_test.go's publish benchmarks call PublishMessage in isolation
// and never reach this layer, so a gate check inserted at the top of
// processCompleteMessage (the resource-alarm gate is planned to land here) would
// otherwise be defended only by the noisier root-package versus benchmarks
// (real TCP round trips). This exercises the plain publish case, no
// confirm mode, no mandatory flag, no transaction, no per-message
// Expiration, the zero-cost path that must stay one atomic load plus one
// not-taken branch once that gate lands.
//
// conn is built with a nil net.Conn: NewConnection documents this as
// supported for tests that never read/write frames, and this scenario
// (non-confirm, non-mandatory, no-route-error-free publish) never touches
// conn.Conn, so there is no listener, pipe, or drain goroutine to add
// scheduling noise to the measurement.
func BenchmarkProcessCompleteMessage(b *testing.B) {
	srv := newProcessCompleteMessageBenchServer(b)

	const queueName = "bench-process-complete"
	if _, err := srv.Broker.DeclareQueue(queueName, false, false, false, nil); err != nil {
		b.Fatalf("DeclareQueue: %v", err)
	}

	conn := protocol.NewConnection(nil)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(uint16(1), ch)

	body := []byte("bench-process-complete-message-body")

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		// Acquire/release through the real pools (protocol.Get*/Put*), the
		// same sequence processHeaderFrame/processBodyFrame use around every
		// real call to processCompleteMessage (basic_handlers.go). A
		// benchmark that instead allocates a fresh
		// PendingMessage/BasicPublishMethod/ContentHeader per iteration
		// measures its own harness overhead, not the hot path: those three
		// struct literals are exactly the "3 allocs/op, 544 B/op" this
		// benchmark would report without the pools, none of
		// it attributable to processCompleteMessage itself.
		method := protocol.GetBasicPublishMethod()
		method.RoutingKey = queueName

		hdr := protocol.GetContentHeader()
		hdr.BodySize = uint64(len(body))

		pendingMsg := protocol.GetPendingMessage()
		pendingMsg.Method = method
		pendingMsg.Header = hdr
		pendingMsg.Body = body
		pendingMsg.Received = uint64(len(body))

		err := srv.processCompleteMessage(conn, 1, pendingMsg)

		protocol.PutBasicPublishMethod(pendingMsg.Method)
		protocol.PutContentHeader(pendingMsg.Header)
		protocol.PutPendingMessage(pendingMsg)

		if err != nil {
			b.Fatal(err)
		}
	}
}
