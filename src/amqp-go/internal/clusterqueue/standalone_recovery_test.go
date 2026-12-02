package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

func recoveryEnvelope(t *testing.T, mode byte) []byte {
	t.Helper()
	flags := uint16(protocol.FlagContentType | protocol.FlagContentEncoding | protocol.FlagHeaders)
	if mode != 0 {
		flags |= protocol.FlagDeliveryMode
	}
	header, err := (&protocol.ContentHeader{
		ClassID: 60, BodySize: 4, ContentType: "text/plain", ContentEncoding: "utf-8",
		Headers: map[string]interface{}{"key": "value"}, DeliveryMode: mode,
		PropertyFlags: flags,
	}).Serialize()
	require.NoError(t, err)
	env := binary.BigEndian.AppendUint32([]byte{clusterpayload.RawEnvelope, 2, 3}, uint32(len(header)))
	return append(append(append(env, "exkey"...), header...), "body"...)
}

func TestStandaloneRecoveryKeepsPersistentFlightsAndOrder(t *testing.T) {
	m := &Machine{}
	queue := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName, QueueSpec: QueueSpec{Durable: true}}).Queue
	session := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: queue.Incarnation, Session: 1, Owner: "old", Prefetch: 2, Deadline: 100}
	require.NoError(t, apply(t, m, session).Err())
	for _, mode := range []byte{1, 2, 1, 2} {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: recoveryEnvelope(t, mode)}).Err())
	}
	for seq := uint64(1); seq <= 2; seq++ {
		session.Kind, session.Sequence = ClaimMessage, seq
		require.NoError(t, apply(t, m, session).Err())
	}

	recovery := QueueCommand{Kind: DiscardTransientMessages}
	result := apply(t, m, recovery)
	require.NoError(t, result.Err())
	require.EqualValues(t, 2, result.Count)
	q := m.state.Queues[queueName]
	require.Empty(t, q.Sessions)
	require.Zero(t, q.unacked)
	require.Len(t, q.Ready, 2)
	require.EqualValues(t, 2, q.Ready[0].ID, "the released flight is back in its place")
	require.True(t, q.Ready[0].Redelivered)
	require.EqualValues(t, 4, q.Ready[1].ID)
	require.False(t, q.Ready[1].Redelivered)
	require.EqualValues(t, 2, m.state.messages)
	require.Zero(t, apply(t, m, recovery).Count)
}

func TestStandaloneRecoveryReadsStoredEnvelopeProperties(t *testing.T) {
	for _, mode := range []byte{0, 1, 2} {
		envelope := recoveryEnvelope(t, mode)
		head := envelope[:len(envelope)-4]
		source := bytes.NewReader(envelope)
		cold := journalBody{journalBodyOrigin: journalBodyOrigin{source: source}, size: len(envelope)}
		dict := journalBody{
			journalBodyOrigin: journalBodyOrigin{source: source, offset: int64(len(head))},
			size:              len(envelope), head: &journalHead{reader: source, size: uint16(len(head))},
		}
		spliced := journalBody{
			journalBodyOrigin: journalBodyOrigin{source: source},
			size:              len(envelope), splice: &journalSplice{prefix: head, rawSkip: len(head), rawSize: len(envelope)},
		}
		packed := bytes.Clone(envelope)
		packed[0] = clusterpayload.PackedEnvelope
		for name, state := range map[string]messageState{
			"inline": {Body: envelope}, "cold": {cold: &cold}, "dictionary": {cold: &dict},
			"spliced": {cold: &spliced}, "packed": {Body: packed},
		} {
			transient, err := state.transientOnRestart()
			require.NoError(t, err, name)
			require.Equal(t, mode <= 1, transient, name)
		}
	}
}

func TestStandaloneRecoveryRefusesToDiscardCorruptJournalMessage(t *testing.T) {
	persistent := recoveryEnvelope(t, 2)
	corrupt := recoveryEnvelope(t, 1)
	headSize := len(corrupt) - len("body")
	for name, body := range map[string]*journalBody{
		"cold record": {
			size: len(corrupt), checksum: crc32.Checksum(persistent, journalBodyChecksum),
			journalBodyOrigin: journalBodyOrigin{source: bytes.NewReader(corrupt)},
		},
		"dictionary header": {
			size: len(corrupt), head: &journalHead{
				reader: bytes.NewReader(corrupt), size: uint16(headSize),
				crc: crc32.Checksum(persistent[:headSize], journalBodyChecksum),
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			message := messageState{ID: 1, cold: body}
			m := &Machine{state: machineState{Queues: map[string]*queueState{
				queueName: {Ready: []messageState{message}},
			}}}
			result := m.discardTransientMessages()
			require.ErrorContains(t, result.storageErr, "checksum mismatch")
			require.Equal(t, []messageState{message}, m.state.Queues[queueName].Ready)
		})
	}
}
