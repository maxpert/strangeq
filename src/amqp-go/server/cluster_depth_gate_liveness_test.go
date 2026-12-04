package server

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// A reader parked on a cluster depth gate takes no liveness breakout: the
// breakout's burst-drain ends only when RX goes quiet, which a producer paced
// by its own confirms never lets happen, so it would run the gate open. The
// gate opens on its consumers' drain or its own stall window only. The reader
// keeps the default liveness interval and runs on synctest's clock, so the
// park outlives that interval ten times over before the drain releases it.
func TestClusterDepthGateParkTakesNoLivenessBreakout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker, clock := newDepthTracker()
		tracker.stall = time.Hour
		describe := &depthDescribe{}
		// Over the mark with a consumer, and an estimate dated an hour ahead,
		// so it stays fresh and no refresh is due.
		require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages, 1), 100, 1))
		clock.advance(time.Hour)
		tracker.observePublish("q", depthOf(clusterDepthHWMMessages, 1), 100, 1)
		clock.advance(-time.Hour)
		srv := &Server{Log: zap.NewNop(), Config: testConfig(), MetricsCollector: &NoOpMetricsCollector{}}
		conn := protocol.NewConnection(nil)
		conn.SetDepthGate(tracker.newGate("q", describe.describe))
		done := make(chan bool, 1)
		go func() { done <- srv.parkReaderWhileDepthBackpressured(conn) }()
		synctest.Wait()
		_, _, parked := srv.PublisherParkStats()
		require.EqualValues(t, 1, parked, "the reader parks over the mark")

		time.Sleep(10 * depthBackpressureLivenessInterval)
		synctest.Wait()
		select {
		case probing := <-done:
			t.Fatalf("the reader left a cluster depth gate over its mark (liveness breakout: %v)", probing)
		default:
		}

		tracker.observeDrain("q", 0)
		synctest.Wait()
		select {
		case probing := <-done:
			require.False(t, probing, "the drain, not a liveness breakout, resumed the reader")
		default:
			t.Fatal("the drain did not wake the parked reader")
		}
	})
}
