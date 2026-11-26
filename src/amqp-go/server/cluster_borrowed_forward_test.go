package server

import (
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

func TestClusterMachineForwardsBorrowedBodyRead(t *testing.T) {
	var m ClusterMachine
	request, err := clusterqueue.EncodeBorrowedBodyRequest([]clusterqueue.BorrowedBodyItem{{DeadLetter: 7, Queue: "dlq"}})
	require.NoError(t, err)
	require.True(t, clusterqueue.IsBorrowedBodyRequest(request))

	capture, size, err := m.CaptureBorrowedBodies(request)
	require.NoError(t, err)
	require.NotNil(t, capture)
	require.Zero(t, size)
	frame, err := capture()
	require.NoError(t, err)
	bodies, err := clusterqueue.DecodeBorrowedBodies(frame, 1)
	require.NoError(t, err)
	require.Len(t, bodies, 1)
	require.False(t, bodies[0].Found, "no loan exists, so the answer is not found")

	_, _, err = m.CaptureBorrowedBodies([]byte{0xa9})
	require.Error(t, err, "a malformed request reaches the machine's validation")
}

func TestClusterBrokerBorrowCounters(t *testing.T) {
	b := NewClusterBroker(&refMoveFixture{})
	require.Zero(t, b.DeadLetterLends()+b.BorrowedOrphans()+b.BorrowReleases()+b.borrowIntegrityFailures.Load())
	b.deadLetterLends.Add(1)
	b.borrowedOrphans.Add(2)
	b.borrowReleases.Add(3)
	require.EqualValues(t, 1, b.DeadLetterLends())
	require.EqualValues(t, 2, b.BorrowedOrphans())
	require.EqualValues(t, 3, b.BorrowReleases())
}
