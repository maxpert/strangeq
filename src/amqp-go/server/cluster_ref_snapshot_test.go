package server

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

type goldenClusterStep struct {
	Op         string
	Name       string
	Type       string
	Key        string
	Queue      string
	Session    uint64
	Owner      string
	Prefetch   uint32
	Consumer   bool
	Durable    bool
	DLX        string
	DLKey      string
	Size       int
	Fill       int
	Count      int
	Attempt    uint64
	RejectedAt int64
}

func goldenClusterBody(size, fill, i int) []byte {
	body := make([]byte, size)
	for j := range body {
		body[j] = byte(fill + (j*7+i)%13)
	}
	return body
}

var goldenClusterScript = []goldenClusterStep{
	{Op: "declare", Queue: "jobs", Durable: true, DLX: "dlx", DLKey: "dead"},
	{Op: "declare", Queue: "plain", Durable: true},
	{Op: "declare", Queue: "scratch"},
	{Op: "open", Queue: "jobs", Session: 1, Owner: "c1", Prefetch: 4, Consumer: true},
	{Op: "open", Queue: "jobs", Session: 2, Owner: "c2", Prefetch: 4, Consumer: true},
	{Op: "open", Queue: "plain", Session: 1, Owner: "p1", Prefetch: 2, Consumer: true},
	{Op: "publish", Queue: "jobs", Size: 1024, Fill: 1, Count: 3},
	{Op: "publish", Queue: "jobs", Size: 40960, Fill: 2, Count: 2},
	{Op: "publish_packed", Queue: "jobs", Size: 65536},
	{Op: "publish", Queue: "jobs", Size: 1024, Fill: 3, Count: 2},
	{Op: "publish", Queue: "plain", Size: 1024, Fill: 4, Count: 2},
	{Op: "publish", Queue: "scratch", Size: 40960, Fill: 5, Count: 1},
	{Op: "claim", Queue: "jobs", Session: 1, Count: 2},
	{Op: "claim", Queue: "jobs", Session: 2, Count: 2},
	{Op: "requeue", Queue: "jobs", Session: 1, Attempt: 1},
	{Op: "claim", Queue: "jobs", Session: 1, Count: 1},
	{Op: "drop", Queue: "jobs", Session: 2, Attempt: 3, RejectedAt: 77},
	{Op: "claim", Queue: "plain", Session: 1, Count: 1},
	{Op: "exchange", Name: "events", Type: "direct", Queue: "jobs", Key: "job.created"},
}

// goldenClusterWires replays goldenClusterScript as shard command wires,
// exchange steps included.
func goldenClusterWires(t *testing.T) [][]byte {
	t.Helper()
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
	for _, s := range goldenClusterScript {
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

// spanJournal serves every command as its own span, and counts the span holds a restore takes
// and gives back. Its span reader reads at absolute journal offsets.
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

func (j *spanJournal) RetainSpan(_, _ int64, n uint32) error {
	j.retained += int(n)
	return nil
}

func (j *spanJournal) ReleaseSpans(holds []clusterproposal.SpanHold) {
	for _, hold := range holds {
		j.released += int(hold.N)
	}
}

func (j *spanJournal) SpanReader() io.ReaderAt { return bytes.NewReader(j.data) }

func applyGolden(t *testing.T, m *ClusterMachine, wires [][]byte, journal *spanJournal) {
	t.Helper()
	for i, wire := range wires {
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

// captureShardSnapshot returns m's snapshot for a machine whose bodies are all
// inline, so it names no journal spans.
func captureShardSnapshot(t *testing.T, m *ClusterMachine) []byte {
	t.Helper()
	state, refs, err := m.CaptureRefSnapshot()()
	require.NoError(t, err)
	require.Empty(t, refs)
	return state
}

func TestClusterMachineRefSnapshotRoundTrip(t *testing.T) {
	var journal spanJournal
	m := NewClusterMachine()
	applyGolden(t, m, goldenClusterWires(t), &journal)
	state, refs, err := m.CaptureRefSnapshot()()
	require.NoError(t, err)
	require.NotEmpty(t, refs)
	require.Equal(t, exchangeSnapshotFormat, state[0], "the exchange header comes first")
	length := int(binary.BigEndian.Uint32(state[1:5]))
	var exchanges exchangeSnapshot
	rest, err := exchanges.UnmarshalMsg(state[5 : 5+length])
	require.NoError(t, err)
	require.Empty(t, rest)
	require.Equal(t, "events", exchanges.Exchanges[0].Name)
	_, err = m.Snapshot()
	require.Error(t, err, "state with body references has no plain encoding")

	target := NewClusterMachine()
	other := &spanJournal{data: journal.data}
	require.NoError(t, target.RestoreRefs(state, refs, other))
	require.Equal(t, m.exchanges, target.exchanges)
	require.Equal(t, m.exchangeBytes, target.exchangeBytes)
	require.Equal(t, m.CheckpointCostBytes(), target.CheckpointCostBytes())
	again, againRefs, err := target.CaptureRefSnapshot()()
	require.NoError(t, err)
	require.Equal(t, state, again)
	require.Equal(t, refs, againRefs)

	// A bad ref set leaves both the exchanges and the queues untouched.
	failing := &spanJournal{data: journal.data}
	broken := NewClusterMachine()
	require.Error(t, broken.RestoreRefs(state, refs[:len(refs)-1], failing))
	require.Empty(t, broken.exchanges)
	require.Equal(t, failing.retained, failing.released, "every hold the failed restore took is given back")
	require.Error(t, broken.RestoreRefs(state[:4], nil, nil))
	require.Error(t, broken.RestoreRefs(append([]byte{1}, state[1:]...), refs, other))
}
