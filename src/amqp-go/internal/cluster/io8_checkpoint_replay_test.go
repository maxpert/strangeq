package cluster

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// io8DictPrefix is one raw envelope header (no exchange, one routing key, an opaque property blob).
// Every record of a batch carries the same bytes, so the encoder stores them once.
func io8DictPrefix(routingKey string) []byte {
	properties := bytes.Repeat([]byte{0x5a}, 96)
	prefix := []byte{clusterpayload.RawEnvelope, 0, byte(len(routingKey))}
	prefix = binary.BigEndian.AppendUint32(prefix, uint32(len(properties)))
	prefix = append(prefix, routingKey...)
	return append(prefix, properties...)
}

// io8DictBody is a 1 KiB body that starts with its own number.
func io8DictBody(n int) []byte {
	body := bytes.Repeat([]byte{byte(n)}, 1024)
	copy(body, fmt.Sprintf("msg-%06d|", n))
	return body
}

// io8DictBatches publishes batches of count 1 KiB messages, one shared header per batch, through
// node, numbering messages from first, and returns the number of the next message.
func io8DictBatches(t *testing.T, s *queueSession, node *Node, first, batches, count int, prefix []byte) int {
	t.Helper()
	records := make([]clusterqueue.PublishRecord, count)
	n := first
	for range batches {
		for i := range records {
			records[i] = clusterqueue.PublishRecord{Prefix: prefix, Body: io8DictBody(n + i)}
		}
		batch, err := clusterqueue.EncodePublishBatchRecords(s.queue, 0, records)
		require.NoError(t, err)
		submitData(t, node, s.queue, batch)
		n += count
	}
	return n
}

// requireEnvelopes claims count messages starting at message number first and requires each to be
// delivered once, in order, as the shared header followed by its body.
func requireEnvelopes(t *testing.T, s *queueSession, node *Node, prefix []byte, first, count int) {
	t.Helper()
	requireEnvelopeBodies(t, s.consume(node, count), prefix, first)
}

// requireEnvelopeBodies requires that bodies are messages first, first+1, ...
// each with its full envelope.
func requireEnvelopeBodies(t *testing.T, bodies [][]byte, prefix []byte, first int) {
	t.Helper()
	for i, got := range bodies {
		want := append(bytes.Clone(prefix), io8DictBody(first+i)...)
		require.Equal(t, want, got, "message %d must be delivered once with its full envelope", first+i)
	}
}

func io8QueueStats(t *testing.T, n *Node) clusterqueue.QueueStats {
	t.Helper()
	var stats clusterqueue.QueueStats
	require.NoError(t, n.group(1).ObserveMachine(func(m clusterraft.Machine) { stats = m.(queueMachine).QueueStats() }))
	return stats
}

// snapshotFiles lists the checkpoint files in a node's journal directory.
func snapshotFiles(t *testing.T, dir string) map[string]bool {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, journalDirectory, "raft-snap-*"))
	require.NoError(t, err)
	found := map[string]bool{}
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue // a live node removed a superseded snapshot after the glob listed it
		}
		require.NoError(t, err)
		if bytes.HasPrefix(raw, []byte("SQSNAP")) {
			found[path] = true
		}
	}
	return found
}

// Dictionary batches committed before a checkpoint come back from the snapshot alone, once each and
// with the full envelope, and the acked ones stay gone. The counters only count at apply, so they
// are checked before the reopen; the byte-exact envelopes prove the restored headers.
func TestIO8CheckpointReplayWithDictionary(t *testing.T) {
	const batches, perBatch, acked = 40, 32, 100
	prefix := io8DictPrefix("io8.dict")
	c := newQueueCluster(t, 1, 1, 0)
	node := c.start(0)
	require.Equal(t, 0, c.leader())
	s := openQueueSession(t, node, "dict-replay")
	total := io8DictBatches(t, s, node, 0, batches, perBatch, prefix)
	requireEnvelopes(t, s, node, prefix, 0, acked)
	stats := io8QueueStats(t, node)
	require.Positive(t, stats.DictBatches, "the batches must have taken the dictionary encoding")
	require.Positive(t, stats.DictHeadedRecords)

	before := snapshotFiles(t, c.cfgs[0].Directory)
	require.NoError(t, node.group(1).Snapshot(t.Context()))
	after := snapshotFiles(t, c.cfgs[0].Directory)
	fresh := 0
	for path := range after {
		if !before[path] {
			fresh++
		}
	}
	require.Positive(t, fresh, "the checkpoint must write a new SQSNAP file")

	c.stop(0)
	node = c.start(0)
	require.Eventually(t, func() bool { return node.Ready() == nil && node.group(1) != nil }, 40*time.Second, 50*time.Millisecond)
	// The reopened node delivers one message by a single claim, then the
	// rest by batch claims: both reply encodings rebuild the envelopes.
	requireEnvelopes(t, s, node, prefix, acked, 1)
	requireEnvelopeBodies(t, s.consumeBatched(node, total-acked-1), prefix, acked+1)
}
