package main

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/stretchr/testify/require"
)

type retryRecoverySubmitter struct {
	machine   *clustermqtt.Machine
	calls     atomic.Int32
	seen      chan struct{}
	always    bool
	failFirst bool
}

func (s *retryRecoverySubmitter) SubmitMQTT(_ context.Context, raw []byte) ([]byte, error) {
	cmd, err := clustermqtt.DecodeCommand(raw)
	if err != nil {
		return nil, err
	}
	if cmd.Op == clustermqtt.OpRecoveryFence {
		call := s.calls.Add(1)
		if call == 1 && s.seen != nil {
			close(s.seen)
		}
		if s.always || (s.failFirst && call == 1) {
			return clustermqtt.EncodeReply(clustermqtt.Reply{Epoch: 1}), nil
		}
	}
	return s.machine.Apply(raw), nil
}

func recoveryTestServer(t *testing.T, submitter *retryRecoverySubmitter, address string) *mqtt.Server {
	t.Helper()
	store, err := mqtt.NewClusterSessionStore(mqtt.ClusterStoreConfig{
		NodeID: 1, Machine: submitter.machine, Submitter: submitter,
	})
	require.NoError(t, err)
	return mqtt.NewServer(mqtt.Config{Address: address, PersistentStore: store})
}

func TestMQTTRecoveryStarterRetriesWithoutOpeningListener(t *testing.T) {
	submitter := &retryRecoverySubmitter{machine: clustermqtt.NewMachine(nil), failFirst: true}
	gateway := recoveryTestServer(t, submitter, "127.0.0.1:0")
	retried := make(chan error, 2)
	ready := make(chan struct{})
	prepareCalls := 0
	starter := startMQTTAfterRecoveryWithTiming(gateway, nil, mqttStartupHooks{
		prepareBridge: func() error {
			prepareCalls++
			if prepareCalls == 1 {
				return cluster.ErrUnavailable
			}
			return nil
		},
		onRetry: func(err error) { retried <- err },
		onReady: func() { close(ready) },
	}, 20*time.Millisecond, 100*time.Millisecond)
	t.Cleanup(func() {
		starter.Stop()
		_ = gateway.Stop()
	})

	select {
	case err := <-retried:
		require.ErrorIs(t, err, cluster.ErrUnavailable)
	case <-time.After(10 * time.Second):
		t.Fatal("bridge preparation failure was not retried")
	}
	require.Nil(t, gateway.Addr(), "MQTT must remain unbound while preparing bridge topology")
	select {
	case err := <-retried:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(10 * time.Second):
		t.Fatal("recovery attempt did not fail")
	}
	require.Nil(t, gateway.Addr(), "MQTT must remain unbound while recovery is retrying")
	select {
	case <-ready:
	case <-time.After(10 * time.Second):
		t.Fatal("MQTT did not start after recovery caught up")
	}
	require.NotNil(t, gateway.Addr())
	require.Equal(t, 2, prepareCalls, "successful bridge preparation must not be repeated")
}

// Stop cancels the recovery attempt in flight and joins it. The attempt's
// timeout and the retry delay are an hour, so a Stop that waited on either
// instead of canceling would never return.
func TestMQTTRecoveryStarterStopCancelsAndJoinsAttempt(t *testing.T) {
	submitter := &retryRecoverySubmitter{
		machine: clustermqtt.NewMachine(nil), seen: make(chan struct{}), always: true,
	}
	gateway := recoveryTestServer(t, submitter, "127.0.0.1:0")
	starter := startMQTTAfterRecoveryWithTiming(gateway, nil, mqttStartupHooks{}, time.Hour, time.Hour)
	select {
	case <-submitter.seen:
	case <-time.After(10 * time.Second):
		t.Fatal("recovery attempt did not start")
	}
	stopped := make(chan struct{})
	go func() {
		starter.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("Stop waited on the recovery attempt instead of canceling it")
	}
	require.Nil(t, gateway.Addr())
}

func TestMQTTRecoveryStarterReportsTerminalBindFailure(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer occupied.Close()
	submitter := &retryRecoverySubmitter{machine: clustermqtt.NewMachine(nil)}
	gateway := recoveryTestServer(t, submitter, occupied.Addr().String())
	fatal := make(chan error, 1)
	ready := make(chan struct{})
	starter := startMQTTAfterRecoveryWithTiming(gateway, nil, mqttStartupHooks{
		onFatal: func(err error) { fatal <- err },
		onReady: func() { close(ready) },
	}, time.Second, time.Millisecond)
	defer starter.Stop()
	select {
	case err := <-fatal:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("occupied MQTT port was not reported as terminal")
	}
	select {
	case <-ready:
		t.Fatal("starter reported ready after terminal bind failure")
	default:
	}
	require.Equal(t, int32(1), submitter.calls.Load(), "bind failures must not retry recovery")
}
