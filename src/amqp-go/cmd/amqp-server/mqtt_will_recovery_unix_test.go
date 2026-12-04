//go:build unix

package main

import (
	"bufio"
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

const mqttWillProcessConfig = "STRANGEQ_TEST_MQTT_WILL_PROCESS_CONFIG"

// This helper follows the production cluster-backed MQTT gateway path, then
// waits to be killed without running any broker or MQTT cleanup hooks.
func TestMQTTWillProcessChild(t *testing.T) {
	path := os.Getenv(mqttWillProcessConfig)
	if path == "" {
		return
	}
	cfg, _, err := config.LoadConfig(path)
	require.NoError(t, err)
	cwd, err := os.Getwd()
	require.NoError(t, err)
	cfg.ResolvePaths(cwd)
	require.NoError(t, cfg.Validate())
	node, err := openCluster(cfg, false)
	require.NoError(t, err)
	mqttConfig := mqtt.Config{Address: cfg.MQTT.Address}
	gateway, err := newMQTTGateway(&mqttConfig, node, server.NewClusterBroker(node))
	require.NoError(t, err)
	recoverCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = gateway.RecoverStoredWills(recoverCtx)
	cancel()
	require.NoError(t, err)
	require.NoError(t, gateway.Start())
	select {}
}

type processMQTTClient struct {
	conn net.Conn
	br   *bufio.Reader
}

func connectProcessMQTT(t *testing.T, address, clientID string, will bool) *processMQTTClient {
	t.Helper()
	var conn net.Conn
	require.Eventually(t, func() bool {
		var err error
		conn, err = net.DialTimeout("tcp", address, 200*time.Millisecond)
		return err == nil
	}, 20*time.Second, 50*time.Millisecond, "MQTT listener did not become ready")
	c := &processMQTTClient{conn: conn, br: bufio.NewReader(conn)}
	t.Cleanup(func() { _ = conn.Close() })
	pkt := &mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT311,
		ClientID: clientID, CleanStart: true, KeepAlive: 30,
	}
	if will {
		pkt.WillFlag = true
		pkt.WillTopic = "status/process-crash"
		pkt.WillPayload = []byte("offline")
		pkt.WillQoS = 1
		pkt.WillRetain = true
	}
	require.NoError(t, mqtt.WritePacket(conn, pkt, mqtt.ProtocolMQTT311))
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	reply, err := mqtt.ReadPacket(c.br, mqtt.ProtocolMQTT311, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	ack, ok := reply.(*mqtt.ConnAckPacket)
	require.True(t, ok)
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
	require.NoError(t, conn.SetReadDeadline(time.Time{}))
	return c
}

func (c *processMQTTClient) read(t *testing.T, timeout time.Duration) (mqtt.Packet, error) {
	t.Helper()
	require.NoError(t, c.conn.SetReadDeadline(time.Now().Add(timeout)))
	return mqtt.ReadPacket(c.br, mqtt.ProtocolMQTT311, mqtt.DefaultMaxPacketSize)
}

func TestMQTTWillRecoveredAfterBrokerSIGKILL(t *testing.T) {
	nodes := newTestCluster(t, 1, 1, 1)
	cfg := nodes[0].config
	cfg.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	cfg.Storage.Durability = interfaces.DurabilityProcess
	_, amqpPort, err := net.SplitHostPort(cfg.Network.Address)
	require.NoError(t, err)
	cfg.Network.Port, err = strconv.Atoi(amqpPort)
	require.NoError(t, err)

	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg.MQTT.Enabled = true
	cfg.MQTT.Address = reserved.Addr().String()
	require.NoError(t, reserved.Close())

	settings := filepath.Join(t.TempDir(), "broker.yaml")
	require.NoError(t, cfg.Save(settings))
	executable, err := os.Executable()
	require.NoError(t, err)

	start := func() func() {
		t.Helper()
		cmd := exec.Command(executable, "-test.run=^TestMQTTWillProcessChild$")
		cmd.Env = append(os.Environ(), mqttWillProcessConfig+"="+settings)
		output, err := os.CreateTemp(filepath.Dir(settings), "mqtt-will-broker-*.log")
		require.NoError(t, err)
		require.NoError(t, output.Close())
		logFile, err := os.OpenFile(output.Name(), os.O_WRONLY|os.O_APPEND, 0600)
		require.NoError(t, err)
		cmd.Stdout, cmd.Stderr = logFile, logFile
		require.NoError(t, cmd.Start())
		crash := func() {
			t.Helper()
			if cmd.ProcessState != nil {
				return
			}
			killErr := cmd.Process.Signal(syscall.SIGKILL)
			waitErr := cmd.Wait()
			_ = logFile.Close()
			if killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
				contents, _ := os.ReadFile(output.Name())
				t.Logf("broker log:\n%s", contents)
				require.NoError(t, killErr)
			}
			var exit *exec.ExitError
			require.ErrorAs(t, waitErr, &exit)
			status, ok := exit.Sys().(syscall.WaitStatus)
			require.True(t, ok)
			require.True(t, status.Signaled())
			require.Equal(t, syscall.SIGKILL, status.Signal())
		}
		t.Cleanup(crash)
		return crash
	}

	crash := start()
	crashedClient := connectProcessMQTT(t, cfg.MQTT.Address, "process-crash-client", true)
	crash() // No MQTT or broker cleanup hooks run.
	// The killed process's socket is closed by the kernel: the read ends.
	_, err = crashedClient.read(t, 10*time.Second)
	require.Error(t, err)

	crash = start()
	observer := connectProcessMQTT(t, cfg.MQTT.Address, "will-observer", false)
	require.NoError(t, mqtt.WritePacket(observer.conn, &mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "status/process-crash", QoS: 1}},
	}, mqtt.ProtocolMQTT311))
	reply, err := observer.read(t, 10*time.Second)
	require.NoError(t, err)
	_, ok := reply.(*mqtt.SubAckPacket)
	require.True(t, ok)
	reply, err = observer.read(t, 10*time.Second)
	require.NoError(t, err)
	recovered, ok := reply.(*mqtt.PublishPacket)
	require.True(t, ok)
	require.True(t, recovered.Retain)
	require.Equal(t, "status/process-crash", recovered.Topic)
	require.Equal(t, []byte("offline"), recovered.Payload)
	_ = observer.conn.Close()

	clearer := connectProcessMQTT(t, cfg.MQTT.Address, "retained-clearer", false)
	require.NoError(t, mqtt.WritePacket(clearer.conn, &mqtt.PublishPacket{
		Topic: "status/process-crash", Payload: nil, QoS: 1, Retain: true, PacketID: 2,
	}, mqtt.ProtocolMQTT311))
	reply, err = clearer.read(t, 10*time.Second)
	require.NoError(t, err)
	_, ok = reply.(*mqtt.PubAckPacket)
	require.True(t, ok)
	crash()

	crash = start()
	secondObserver := connectProcessMQTT(t, cfg.MQTT.Address, "second-observer", false)
	require.NoError(t, mqtt.WritePacket(secondObserver.conn, &mqtt.SubscribePacket{
		PacketID: 3, Subscriptions: []mqtt.Subscription{{TopicFilter: "status/process-crash", QoS: 1}},
	}, mqtt.ProtocolMQTT311))
	reply, err = secondObserver.read(t, 10*time.Second)
	require.NoError(t, err)
	_, ok = reply.(*mqtt.SubAckPacket)
	require.True(t, ok)
	// A Will the restart replayed was published by recovery before the
	// listener opened (RecoverStoredWills), so it is the retained message,
	// which the subscribe handler queues right after the SUBACK, before the
	// session's next packet is read. The observer's own publish, delivered back
	// to it (MQTT 3.1.1 has no No Local), is queued behind it in the same
	// outbox, so the first PUBLISH the observer reads is the replay if there
	// is one.
	require.NoError(t, mqtt.WritePacket(secondObserver.conn, &mqtt.PublishPacket{
		Topic: "status/process-crash", Payload: []byte("marker"), QoS: 1, PacketID: 4,
	}, mqtt.ProtocolMQTT311))
	for {
		reply, err = secondObserver.read(t, 10*time.Second)
		require.NoError(t, err)
		if _, isAck := reply.(*mqtt.PubAckPacket); isAck {
			continue
		}
		publish, ok := reply.(*mqtt.PublishPacket)
		require.True(t, ok, "got %T", reply)
		require.Equal(t, "marker", string(publish.Payload), "completed recovered Will replayed after another restart: %+v", publish)
		break
	}
	crash()
}
