package server

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

type goldenClusterStep struct {
	Op         string `json:"op"`
	Name       string `json:"name"`
	Type       string `json:"type"`
	Key        string `json:"key"`
	Queue      string `json:"queue"`
	Session    uint64 `json:"session"`
	Owner      string `json:"owner"`
	Prefetch   uint32 `json:"prefetch"`
	Consumer   bool   `json:"consumer"`
	Durable    bool   `json:"durable"`
	DLX        string `json:"dlx"`
	DLKey      string `json:"dlkey"`
	Size       int    `json:"size"`
	Fill       int    `json:"fill"`
	Count      int    `json:"count"`
	Attempt    uint64 `json:"attempt"`
	RejectedAt int64  `json:"rejected_at"`
}

func goldenClusterBody(size, fill, i int) []byte {
	body := make([]byte, size)
	for j := range body {
		body[j] = byte(fill + (j*7+i)%13)
	}
	return body
}

// goldenClusterWires replays the script shared with the clusterqueue golden
// test as shard command wires, exchange steps included.
func goldenClusterWires(t *testing.T) [][]byte {
	t.Helper()
	raw, err := os.ReadFile("../internal/clusterqueue/testdata/v2_golden_script.json")
	require.NoError(t, err)
	var script struct{ Steps []goldenClusterStep }
	require.NoError(t, json.Unmarshal(raw, &script))
	incarnation := map[string]clusterqueue.QueueID{}
	sequence := map[[2]any]uint64{}
	owners := map[[2]any]string{}
	var wires [][]byte
	add := func(c clusterqueue.QueueCommand) {
		wire, err := clusterqueue.EncodeCommand(c)
		require.NoError(t, err)
		wires = append(wires, wire)
	}
	session := func(s goldenClusterStep, kind clusterqueue.QueueCommandKind) clusterqueue.QueueCommand {
		key := [2]any{s.Queue, s.Session}
		sequence[key]++
		return clusterqueue.QueueCommand{Kind: kind, Queue: s.Queue, Incarnation: incarnation[s.Queue],
			Session: clusterqueue.SessionID(s.Session), Owner: owners[key], Sequence: sequence[key]}
	}
	for _, s := range script.Steps {
		count := max(s.Count, 1)
		switch s.Op {
		case "declare":
			incarnation[s.Queue] = clusterqueue.QueueID(len(incarnation) + 1)
			spec := clusterqueue.QueueSpec{Durable: s.Durable}
			if s.DLX != "" {
				spec.DeadLetter = &clusterqueue.DeadLetterPolicy{Exchange: s.DLX, RoutingKey: s.DLKey, HasRoutingKey: true}
			}
			add(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: s.Queue, QueueSpec: spec})
		case "open":
			owners[[2]any{s.Queue, s.Session}] = s.Owner
			add(clusterqueue.QueueCommand{Kind: clusterqueue.OpenQueueSession, Queue: s.Queue, Incarnation: incarnation[s.Queue],
				Session: clusterqueue.SessionID(s.Session), Owner: s.Owner, Prefetch: s.Prefetch, Consumer: s.Consumer, Deadline: 1000})
		case "publish":
			for i := range count {
				add(clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: s.Queue, Body: goldenClusterBody(s.Size, s.Fill, i)})
			}
		case "publish_packed":
			body := bytes.Repeat([]byte("ABCD"), s.Size/4)
			header := make([]byte, 21)
			header[0] = clusterpayload.PackedEnvelope
			binary.BigEndian.PutUint32(header[3:7], 14)
			binary.BigEndian.PutUint64(header[11:19], uint64(len(body)))
			wire, err := clusterqueue.EncodePublishCommand(s.Queue, incarnation[s.Queue],
				clusterqueue.PublishRecord{Prefix: header, Body: clusterpayload.Pack(body), Packed: true})
			require.NoError(t, err)
			wires = append(wires, wire)
		case "claim":
			for range count {
				add(session(s, clusterqueue.ClaimMessage))
			}
		case "requeue", "drop":
			kind := map[string]clusterqueue.QueueCommandKind{"requeue": clusterqueue.RequeueMessage, "drop": clusterqueue.DropMessage}[s.Op]
			c := session(s, kind)
			c.Attempt, c.RejectedAt = clusterqueue.AttemptID(s.Attempt), s.RejectedAt
			add(c)
		case "exchange":
			for _, request := range []clusterExchangeCommand{
				{Kind: exchangeDeclare, Name: s.Name, Exchange: clusterExchange{Name: s.Name, Type: s.Type, Durable: true}},
				{Kind: exchangeBind, Name: s.Name, Binding: clusterBinding{
					Target: clusterTarget{Queue: s.Queue, Incarnation: incarnation[s.Queue]}, Key: s.Key}},
			} {
				wire, err := exchangeRequest(request)
				require.NoError(t, err)
				wires = append(wires, wire)
			}
		default:
			t.Fatalf("unknown golden op %q", s.Op)
		}
	}
	return wires
}

// spanJournal serves every command as its own span. Span readers start at offset 0.
type spanJournal struct {
	data               []byte
	retained, released int
}

type journalSpanCommand struct {
	*bytes.Reader
	start, end int64
}

func (s journalSpanCommand) JournalSpan() (int64, int64, int64) { return s.start, s.end, s.start }

func (j *spanJournal) source(wire []byte) io.ReaderAt {
	start := int64(len(j.data))
	j.data = append(j.data, wire...)
	return journalSpanCommand{Reader: bytes.NewReader(wire), start: start, end: start + int64(len(wire))}
}

func (j *spanJournal) retain(start, end int64) (io.ReaderAt, func(), error) {
	j.retained++
	return bytes.NewReader(j.data[start:end]), func() { j.released++ }, nil
}

func applyGolden(t *testing.T, m *ClusterMachine, wires [][]byte, journal *spanJournal, upgradeLast bool) {
	t.Helper()
	for i, wire := range wires {
		if upgradeLast && i == len(wires)-1 {
			upgrade, err := clusterqueue.EncodeUpgradeMachine(clusterqueue.MachineVersionIndexed)
			require.NoError(t, err)
			_, err = m.ApplyCommitted(upgrade, true)
			require.NoError(t, err)
		}
		var source io.ReaderAt
		if journal != nil && wire[0] != exchangePrefix {
			source = journal.source(wire)
		}
		reply, err := m.ApplyJournaled(wire, true, source)
		require.NoError(t, err, "step %d", i)
		if wire[0] != exchangePrefix {
			response, err := clusterqueue.DecodeResponse(reply)
			require.NoError(t, err)
			require.NoError(t, response.Err(), "step %d", i)
		}
	}
}

func TestClusterMachineVersionZeroSnapshotByteIdentical(t *testing.T) {
	fixture, err := os.ReadFile("testdata/v2_golden_cluster.bin")
	require.NoError(t, err)
	wires := goldenClusterWires(t)
	for name, journal := range map[string]*spanJournal{"span source": {}, "nil source": nil} {
		m := NewClusterMachine()
		applyGolden(t, m, wires, journal, false)
		state, refs, legacy, err := m.CaptureRefSnapshot()()
		require.NoError(t, err)
		require.True(t, legacy, name)
		require.Nil(t, refs, name)
		require.Equal(t, fixture, state, name)
		plain, err := m.Snapshot()
		require.NoError(t, err)
		require.Equal(t, fixture, plain, name)

		restored := NewClusterMachine()
		require.NoError(t, restored.RestoreRefs(fixture, nil, nil))
		again, err := restored.Snapshot()
		require.NoError(t, err)
		require.Equal(t, fixture, again, name)
	}
}

func TestClusterMachineRefSnapshotRoundTrip(t *testing.T) {
	var journal spanJournal
	m := NewClusterAssignmentMachine()
	applyGolden(t, m, goldenClusterWires(t), &journal, true)
	require.EqualValues(t, clusterqueue.MachineVersionIndexed, m.queues.MachineVersion())
	state, refs, legacy, err := m.CaptureRefSnapshot()()
	require.NoError(t, err)
	require.False(t, legacy)
	require.NotEmpty(t, refs)
	require.Equal(t, byte(1), state[0], "the exchange header comes first, as in v2")
	length := int(binary.BigEndian.Uint32(state[1:5]))
	var exchanges map[string]clusterExchange
	require.NoError(t, json.Unmarshal(state[5:5+length], &exchanges))
	require.Contains(t, exchanges, "events")
	_, err = m.Snapshot()
	require.Error(t, err, "indexed state has no legacy encoding")

	target := NewClusterAssignmentMachine()
	other := &spanJournal{data: journal.data}
	require.NoError(t, target.RestoreRefs(state, refs, other.retain))
	require.Equal(t, m.exchanges, target.exchanges)
	require.Equal(t, m.exchangeBytes, target.exchangeBytes)
	require.Equal(t, m.CheckpointCostBytes(), target.CheckpointCostBytes())
	again, againRefs, _, err := target.CaptureRefSnapshot()()
	require.NoError(t, err)
	require.Equal(t, state, again)
	require.Equal(t, refs, againRefs)

	// A bad ref set leaves both the exchanges and the queues untouched.
	failing := &spanJournal{data: journal.data}
	broken := NewClusterAssignmentMachine()
	require.Error(t, broken.RestoreRefs(state, refs[:len(refs)-1], failing.retain))
	require.Empty(t, broken.exchanges)
	require.Equal(t, failing.retained, failing.released, "every lease from the failed restore is released")
	require.Error(t, broken.RestoreRefs(state[:4], nil, nil))
	require.Error(t, broken.RestoreRefs(append([]byte{2}, state[1:]...), refs, other.retain))
}
