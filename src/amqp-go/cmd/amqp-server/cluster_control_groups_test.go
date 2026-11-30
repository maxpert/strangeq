package main

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

func TestClusterControlGroupsSurviveDisabledListeners(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Storage.Path = t.TempDir()
	cfg.Cluster.Shards = 1
	cfg.MQTT.Enabled = true
	cfg.Management.Enabled = true

	node, err := openCluster(cfg, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	authenticator := auth.NewRaftAuthenticator(node.AuthMachine(), clusterAuthSubmitter{node: node})
	require.NoError(t, authenticator.UpsertUser(ctx, "device", "password", nil, nil, false, nil, nil, false))
	raw, err := clustermqtt.EncodeCommand(clustermqtt.Command{
		Op: clustermqtt.OpSetRetained,
		SetRetained: &clustermqtt.SetRetainedCmd{
			Topic: "devices/status", Payload: []byte("active"), QoS: 1, NowUnixNS: time.Now().UnixNano(),
		},
	})
	require.NoError(t, err)
	reply, err := node.SubmitMQTT(ctx, raw)
	require.NoError(t, err)
	_, err = clustermqtt.DecodeReply(reply)
	require.NoError(t, err)
	require.NoError(t, node.Close())

	cfg.MQTT.Enabled = false
	cfg.Management.Enabled = false
	cfg.Security.AuthenticationEnabled = false
	reopened, err := openCluster(cfg, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.Contains(t, reopened.AuthMachine().View().Users, "device")
	msg, exists := reopened.MQTTMachine().Retained("devices/status")
	require.True(t, exists)
	require.Equal(t, "active", string(msg.Payload))
}
