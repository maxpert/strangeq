package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/stretchr/testify/require"
)

type goldenStep struct {
	Op         string `json:"op"`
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

func goldenBody(size, fill, i int) []byte {
	body := make([]byte, size)
	for j := range body {
		body[j] = byte(fill + (j*7+i)%13)
	}
	return body
}

// goldenWires turns the committed script into queue command wires. Exchange
// steps belong to the cluster fixture and are skipped here.
func goldenWires(t *testing.T) [][]byte {
	t.Helper()
	raw, err := os.ReadFile("testdata/v2_golden_script.json")
	require.NoError(t, err)
	var script struct{ Steps []goldenStep }
	require.NoError(t, json.Unmarshal(raw, &script))
	incarnation := map[string]QueueID{}
	sequence := map[[2]any]uint64{}
	owners := map[[2]any]string{}
	var wires [][]byte
	add := func(c QueueCommand) {
		wire, err := EncodeCommand(c)
		require.NoError(t, err)
		wires = append(wires, wire)
	}
	session := func(s goldenStep, kind QueueCommandKind) QueueCommand {
		key := [2]any{s.Queue, s.Session}
		sequence[key]++
		return QueueCommand{Kind: kind, Queue: s.Queue, Incarnation: incarnation[s.Queue], Session: SessionID(s.Session),
			Owner: owners[key], Sequence: sequence[key]}
	}
	for _, s := range script.Steps {
		count := max(s.Count, 1)
		switch s.Op {
		case "declare":
			incarnation[s.Queue] = QueueID(len(incarnation) + 1)
			spec := QueueSpec{Durable: s.Durable}
			if s.DLX != "" {
				spec.DeadLetter = &DeadLetterPolicy{Exchange: s.DLX, RoutingKey: s.DLKey, HasRoutingKey: true}
			}
			add(QueueCommand{Kind: DeclareQueue, Queue: s.Queue, QueueSpec: spec})
		case "open":
			owners[[2]any{s.Queue, s.Session}] = s.Owner
			c := QueueCommand{Kind: OpenQueueSession, Queue: s.Queue, Incarnation: incarnation[s.Queue], Session: SessionID(s.Session),
				Owner: s.Owner, Prefetch: s.Prefetch, Consumer: s.Consumer, Deadline: 1000}
			add(c)
		case "publish":
			for i := range count {
				add(QueueCommand{Kind: PublishMessage, Queue: s.Queue, Body: goldenBody(s.Size, s.Fill, i)})
			}
		case "publish_packed":
			body := bytes.Repeat([]byte("ABCD"), s.Size/4)
			header := make([]byte, 21)
			header[0] = clusterpayload.PackedEnvelope
			binary.BigEndian.PutUint32(header[3:7], 14)
			binary.BigEndian.PutUint64(header[11:19], uint64(len(body)))
			wire, err := EncodePublishCommand(s.Queue, incarnation[s.Queue],
				PublishRecord{Prefix: header, Body: clusterpayload.Pack(body), Packed: true})
			require.NoError(t, err)
			wires = append(wires, wire)
		case "claim":
			for range count {
				add(session(s, ClaimMessage))
			}
		case "requeue", "drop":
			kind := map[string]QueueCommandKind{"requeue": RequeueMessage, "drop": DropMessage}[s.Op]
			c := session(s, kind)
			c.Attempt, c.RejectedAt = AttemptID(s.Attempt), s.RejectedAt
			add(c)
		case "exchange":
		default:
			t.Fatalf("unknown golden op %q", s.Op)
		}
	}
	return wires
}
