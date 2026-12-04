package mqtt

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// releasedGate is over its mark until release, which wakes its parked reader.
type releasedGate struct {
	over   atomic.Bool
	checks atomic.Int32
	wake   chan struct{}
}

func (g *releasedGate) AtHighWaterMark() bool {
	g.checks.Add(1)
	return g.over.Load()
}

func (g *releasedGate) Wake() (<-chan struct{}, time.Duration) { return g.wake, 0 }

func (g *releasedGate) release() {
	g.over.Store(false)
	g.wake <- struct{}{}
}

// A paced publisher parks on its gate and the gate's release wakes it: it asks
// the gate once before it parks, once as it parks, once when woken, and never
// in between.
func TestParkedPublisherWakesOnTheGateRelease(t *testing.T) {
	s := &Server{paceLiveness: time.Hour}
	sess := &clientSession{done: make(chan struct{})}
	gate := &releasedGate{wake: make(chan struct{}, 1)}
	gate.over.Store(true)
	sess.pacer.arm(gate)
	done := make(chan bool, 1)
	go func() { done <- s.parkPublisher(sess) }()
	require.Eventually(t, sess.pacer.flow.Load, 5*time.Second, time.Millisecond, "the publisher parks")
	select {
	case <-done:
		t.Fatal("the publisher resumed with its gate closed")
	case <-time.After(50 * time.Millisecond):
	}
	require.EqualValues(t, 2, gate.checks.Load(), "a parked publisher does not poll its gate")
	gate.release()
	select {
	case resumed := <-done:
		require.True(t, resumed)
	case <-time.After(5 * time.Second):
		t.Fatal("the release did not wake the parked publisher")
	}
	require.EqualValues(t, 3, gate.checks.Load())
	require.Nil(t, sess.pacer.gate.Load(), "the opened gate is dropped")
	require.False(t, sess.pacer.flow.Load())
}
