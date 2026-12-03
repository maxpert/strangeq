package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The shared deadline bounds a call as clusterRPCDeadline does, give or take an eighth: it ends
// between seven eighths of the bound and one bound after it is handed out.
func TestRPCDeadlineEndsWithinOneBound(t *testing.T) {
	var d rpcDeadline
	for range 3 {
		start := time.Now()
		deadline, ok := d.context().Deadline()
		require.True(t, ok)
		require.WithinRange(t, deadline, start.Add(clusterRPCDeadline-clusterRPCDeadline/8), time.Now().Add(clusterRPCDeadline))
	}
	stale := &rpcDeadlineContext{Context: context.Background(), end: time.Now().Add(clusterRPCDeadline - clusterRPCDeadline/8 - time.Millisecond)}
	d.current.Store(stale)
	_, ok := d.context().Deadline()
	require.True(t, ok, "a context with less than seven eighths of a bound left is renewed")
	require.Zero(t, testing.AllocsPerRun(1000, func() { _ = d.context() }), "a fresh deadline is handed out as it is")
}
