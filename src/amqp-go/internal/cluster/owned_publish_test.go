package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

func testOwnedCommand(t *testing.T, body string) *clusterproposal.Owned {
	t.Helper()
	allocation := make([]byte, clusterproposal.PrefixBytes+len(body))
	copy(allocation[clusterproposal.PrefixBytes:], body)
	owned, err := clusterproposal.Adopt(allocation)
	require.NoError(t, err)
	return owned
}

func TestOwnedPublishNodeRoutingPreservesOrderAndStandardFallback(t *testing.T) {
	for _, process := range []bool{true, false} {
		name := "full-durability-fallback"
		if process {
			name = "local-process"
		}
		t.Run(name, func(t *testing.T) {
			cfg := localTestConfig(t)
			cfg.ProcessDurability = process
			node, err := OpenLocal(cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = node.Close() })
			require.Eventually(t, func() bool { g := node.group(1); return g != nil && g.Leader() == node.cfg.Peer.ID }, 10*time.Second, 10*time.Millisecond)
			require.Equal(t, process, node.SupportsOwnedPublishes())
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			_, err = node.Submit(ctx, "jobs", []byte("before"))
			require.NoError(t, err)
			owned := testOwnedCommand(t, "owned")
			reply, err := node.SubmitOwned(ctx, "jobs", owned)
			require.NoError(t, err)
			require.JSONEq(t, `["before","owned"]`, string(reply))
			_, err = node.SubmitOwned(ctx, "jobs", owned)
			require.ErrorIs(t, err, clusterproposal.ErrConsumed)
			reply, err = node.Submit(ctx, "jobs", []byte("after"))
			require.NoError(t, err)
			require.JSONEq(t, `["before","owned","after"]`, string(reply))
		})
	}
}

type uncertainOwnedMachine struct {
	testMachine
	calls int
}

func (m *uncertainOwnedMachine) ApplyJournaled(data []byte, _ bool, _ io.ReaderAt) ([]byte, error) {
	m.calls++
	m.Apply(data)
	return nil, errors.New("injected committed apply result failure")
}

func TestOwnedPublishNodeDoesNotRetryAmbiguousResult(t *testing.T) {
	cfg := localTestConfig(t)
	cfg.ProcessDurability = true
	machine := &uncertainOwnedMachine{}
	cfg.NewMachine = func(uint64) clusterraft.Machine { return machine }
	node, err := OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close() })
	require.Eventually(t, func() bool { g := node.group(1); return g != nil && g.Leader() == node.cfg.Peer.ID }, 10*time.Second, 10*time.Millisecond)
	owned := testOwnedCommand(t, "only-once")
	_, err = node.SubmitOwned(t.Context(), "jobs", owned)
	require.ErrorIs(t, err, ErrUncertain)
	require.Equal(t, 1, machine.calls, "a committed ambiguous apply must not reenter routing")
	_, err = node.SubmitOwned(t.Context(), "jobs", owned)
	require.ErrorIs(t, err, clusterproposal.ErrConsumed)
	require.Equal(t, 1, machine.calls)
}

// Pooled owned storage returns to the pool when SubmitOwned ends, after Raft
// cloned the command, and never when the command took the ordinary path, which
// can hand the bytes to a transport that reads them later. Race builds poison
// released storage, so a release before the last read commits 0xA5 bytes.
func TestOwnedPublishPooledStorageRecyclesAfterTheLastRead(t *testing.T) {
	const n = 3*64<<10 - 1000 // a size class no other test in this package uses
	for _, process := range []bool{true, false} {
		name := "full-durability-escapes"
		if process {
			name = "local-process-recycles"
		}
		t.Run(name, func(t *testing.T) {
			cfg := localTestConfig(t)
			cfg.ProcessDurability = process
			node, err := OpenLocal(cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = node.Close() })
			require.Eventually(t, func() bool { g := node.group(1); return g != nil && g.Leader() == node.cfg.Peer.ID }, 10*time.Second, 10*time.Millisecond)
			body := bytes.Repeat([]byte{'k'}, n-clusterproposal.PrefixBytes)
			backing := clusterproposal.Storage(n)
			require.NotNil(t, backing)
			frame := append(backing[:clusterproposal.PrefixBytes:n], body...)
			owned, err := clusterproposal.AdoptPooled(backing, len(frame))
			require.NoError(t, err)
			reply, err := node.SubmitOwned(t.Context(), "jobs", owned)
			require.NoError(t, err)
			var applied []string
			require.NoError(t, json.Unmarshal(reply, &applied))
			require.Equal(t, []string{string(body)}, applied, "the committed command must be the bytes submitted")
			next := clusterproposal.Storage(n)
			if process {
				require.Same(t, &backing[:1][0], &next[:1][0], "the process path recycles at the end of SubmitOwned")
			} else {
				require.NotSame(t, &backing[:1][0], &next[:1][0], "an escaped command must not be recycled")
				require.Equal(t, body, frame[clusterproposal.PrefixBytes:], "an escaped command is never poisoned")
			}
		})
	}
}
