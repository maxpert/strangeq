//go:build unix

package main

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Process mode, 10k tagged 1 KiB messages that share one header per second. Batches dedupe the
// header, half the messages are acked, the process is killed, and the restarted broker must
// deliver the other half once each, with the full envelope.
func TestIO8DictReplayAfterKill(t *testing.T) {
	const queue, count, half = "io8-dict-replay", 10000, 5000
	freePort := func() int {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer l.Close()
		return l.Addr().(*net.TCPAddr).Port
	}
	amqpPort, telemetryPort := freePort(), freePort()
	cfg := config.DefaultConfig()
	cfg.Storage.Path = t.TempDir()
	cfg.Storage.Durability = interfaces.DurabilityProcess
	cfg.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	cfg.Network.Address, cfg.Network.Port = "127.0.0.1", amqpPort
	cfg.Telemetry.Enabled, cfg.Telemetry.Address, cfg.Telemetry.Port = true, "127.0.0.1", telemetryPort
	settings := filepath.Join(t.TempDir(), "broker.yaml")
	require.NoError(t, cfg.Save(settings))
	executable, err := os.Executable()
	require.NoError(t, err)
	url := "amqp://guest:guest@127.0.0.1:" + strconv.Itoa(amqpPort) + "/"

	start := func() (crash func()) {
		t.Helper()
		cmd := exec.Command(executable, "-test.run=^TestProcessDurabilityCLIChild$")
		cmd.Env = append(os.Environ(), processDurabilityCLIConfig+"="+settings)
		output, err := os.CreateTemp(filepath.Dir(settings), "broker-*.log")
		require.NoError(t, err)
		defer output.Close()
		cmd.Stdout, cmd.Stderr = output, output
		require.NoError(t, cmd.Start())
		crash = func() {
			if cmd.ProcessState != nil {
				return
			}
			_ = cmd.Process.Signal(syscall.SIGKILL)
			_ = cmd.Wait()
			if t.Failed() {
				if log, err := os.ReadFile(output.Name()); err == nil {
					t.Log(string(log[max(0, len(log)-4096):]))
				}
			}
		}
		t.Cleanup(crash)
		return crash
	}
	dial := func() *amqp.Connection {
		t.Helper()
		var conn *amqp.Connection
		require.Eventually(t, func() bool {
			c, err := amqp.Dial(url)
			if err != nil {
				return false
			}
			conn = c
			return true
		}, 30*time.Second, 50*time.Millisecond)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	scrapeDictBatches := func() float64 {
		t.Helper()
		resp, err := http.Get("http://127.0.0.1:" + strconv.Itoa(telemetryPort) + "/metrics")
		require.NoError(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		var total float64
		for _, m := range regexp.MustCompile(`(?m)^[a-z_]*cluster_dict_batches_total(?:\{[^}]*\})? ([0-9.e+]+)$`).FindAllSubmatch(raw, -1) {
			v, err := strconv.ParseFloat(string(m[1]), 64)
			require.NoError(t, err)
			total += v
		}
		return total
	}
	seconds := make([]int64, count)
	body := func(i int) []byte {
		b := make([]byte, 1024)
		for j := range b {
			b[j] = byte((j*31 + i*17) % 251)
		}
		binary.BigEndian.PutUint64(b, uint64(i))
		return b
	}
	check := func(i int, m amqp.Delivery) {
		t.Helper()
		require.Equal(t, i, int(binary.BigEndian.Uint64(m.Body)), "delivery order or duplicate")
		require.Equal(t, body(i), m.Body)
		require.Equal(t, "application/x-io8", m.ContentType)
		require.Equal(t, "fixed", m.Headers["io8"])
		require.Equal(t, seconds[i], m.Headers["second"], "full envelope header of message %d", i)
	}
	// drain consumes messages first..last-1 in order and acks them. Acks go
	// out per full prefetch window, so the broker can never have sent past the
	// window being read: the consumer is canceled before the last window is
	// acked, and no delivery past last-1 exists. The ready count then is exact.
	const window = 500
	drain := func(ch *amqp.Channel, first, last int) {
		t.Helper()
		require.Zero(t, (last-first)%window)
		require.NoError(t, ch.Qos(window, 0, false))
		deliveries, err := ch.Consume(queue, "io8-drain", false, false, false, false, nil)
		require.NoError(t, err)
		var held amqp.Delivery
		for i := first; i < last; i++ {
			select {
			case m, ok := <-deliveries:
				require.True(t, ok, "consumer closed before message %d", i)
				check(i, m)
				held = m
			case <-time.After(30 * time.Second):
				t.Fatalf("message %d never arrived", i)
			}
			if (i+1-first)%window == 0 && i+1 < last {
				require.NoError(t, held.Ack(true))
			}
		}
		require.NoError(t, ch.Cancel("io8-drain", false))
		require.NoError(t, held.Ack(true))
		info, err := ch.QueueInspect(queue)
		require.NoError(t, err)
		require.Equal(t, count-last, info.Messages)
	}

	crash := start()
	ch, err := dial().Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	confirms := make([]*amqp.DeferredConfirmation, count)
	for i := range count {
		seconds[i] = time.Now().Unix()
		confirms[i], err = ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, true, false, amqp.Publishing{
			DeliveryMode: amqp.Persistent, ContentType: "application/x-io8",
			Headers: amqp.Table{"io8": "fixed", "second": seconds[i]}, Body: body(i),
		})
		require.NoError(t, err)
	}
	for i, c := range confirms {
		ok, err := c.WaitContext(ctx)
		require.NoError(t, err)
		require.True(t, ok, "message %d must be confirmed before the kill", i)
	}
	require.Positive(t, scrapeDictBatches(), "no header-dictionary batch was applied")
	drain(ch, 0, half)
	crash()

	crash = start()
	ch, err = dial().Channel()
	require.NoError(t, err)
	info, err := ch.QueueInspect(queue)
	require.NoError(t, err)
	require.Equal(t, count-half, info.Messages)
	drain(ch, half, count)
	_, found, err := ch.Get(queue, false)
	require.NoError(t, err)
	require.False(t, found, "an acked or delivered message came back")
	crash()
}
