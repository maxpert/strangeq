package mqtt

import (
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

func TestRouteDeliversLocallyBeforePeerFanoutCompletes(t *testing.T) {
	peerStarted := make(chan struct{})
	releasePeer := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releasePeer) }) }
	t.Cleanup(release)
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, nil)
	subscribeOnPeer(t, machine, 8, "peer-subscriber", "jobs/#")
	claim, err := store.ClaimSession(t.Context(), ClaimSessionRequest{ClientID: "local-client", CleanSession: true, NowUnixNS: 1})
	require.NoError(t, err)
	server := NewServer(Config{
		PersistentStore: store,
		ForwardLive: func(nodes []uint64, _ string, _ []byte, _ byte, _ bool, _ Properties, _ []SharedTarget) int {
			require.Equal(t, []uint64{8}, nodes, "forwarded to the node with interest only")
			close(peerStarted)
			<-releasePeer
			return 3
		},
	})
	ready := make(chan struct{})
	close(ready)
	local := &clientSession{
		epoch:         claim.Epoch,
		clientID:      "local-client",
		ready:         ready,
		done:          make(chan struct{}),
		outbox:        newPublishOutbox(1),
		subscriptions: map[string]SubscriptionOptions{"jobs/#": {}},
	}
	server.clients[local.clientID] = local
	require.True(t, server.trie.Subscribe(local.clientID, "jobs/#", SubscriptionOptions{QoS: 0}))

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
	message := local.outbox.pop(time.Second)
	require.NotNil(t, message, "local delivery waited for peer fanout")
	require.Equal(t, "jobs/one", message.Topic)
	require.Equal(t, []byte("payload"), message.Payload)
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
