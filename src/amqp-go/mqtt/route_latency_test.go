package mqtt

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRouteDeliversLocallyBeforePeerFanoutCompletes(t *testing.T) {
	peerStarted := make(chan struct{})
	releasePeer := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releasePeer) }) }
	t.Cleanup(release)
	server := NewServer(Config{
		ForwardLive: func(string, []byte, byte, Properties, []SharedTarget) (int, map[uint64]bool) {
			close(peerStarted)
			<-releasePeer
			return 3, map[uint64]bool{1: true, 2: true}
		},
	})
	ready := make(chan struct{})
	close(ready)
	local := &clientSession{
		clientID:      "local-client",
		ready:         ready,
		done:          make(chan struct{}),
		outbox:        make(chan *PublishPacket, 1),
		subscriptions: map[string]byte{"jobs/#": 0},
	}
	server.clients[local.clientID] = local
	require.True(t, server.trie.Subscribe(local.clientID, "jobs/#", 0))

	type result struct {
		delivered int
		err       error
	}
	resultCh := make(chan result, 1)
	go func() {
		delivered, err := server.PublishInternalResult("jobs/one", []byte("payload"), 1, false)
		resultCh <- result{delivered: delivered, err: err}
	}()

	select {
	case <-peerStarted:
	case <-time.After(time.Second):
		t.Fatal("peer fanout did not start")
	}
	select {
	case message := <-local.outbox:
		require.Equal(t, "jobs/one", message.Topic)
		require.Equal(t, []byte("payload"), message.Payload)
	case <-time.After(time.Second):
		t.Fatal("local delivery waited for peer fanout")
	}
	select {
	case got := <-resultCh:
		t.Fatalf("publish completed before peer outcome accounting: %+v", got)
	default:
	}

	release()
	select {
	case got := <-resultCh:
		require.NoError(t, got.err)
		require.Equal(t, 4, got.delivered, "publish result must include local and every peer delivery")
	case <-time.After(time.Second):
		t.Fatal("publish did not complete after peer fanout")
	}
}
