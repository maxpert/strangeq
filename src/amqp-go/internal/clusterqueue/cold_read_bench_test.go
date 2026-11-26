package clusterqueue

import (
	"bytes"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// coldBenchJournal is a journal file that counts ReadAt calls, so every read
// is a real pread. Its sources have a span, a retain and a range reader, so the
// same file measures a tree with or without coalescing.
type coldBenchJournal struct {
	file  *os.File
	reads atomic.Int64
}

func (j *coldBenchJournal) ReadAt(p []byte, off int64) (int, error) {
	j.reads.Add(1)
	return j.file.ReadAt(p, off)
}

type coldBenchSource struct {
	journal    *coldBenchJournal
	start, end int64
}

func (s *coldBenchSource) ReadAt(p []byte, x int64) (int, error) {
	return s.journal.ReadAt(p, s.start+x)
}
func (s *coldBenchSource) JournalSpan() (int64, int64, int64)   { return s.start, s.end, s.start }
func (s *coldBenchSource) Retain() (io.ReaderAt, func(), error) { return s, func() {}, nil }
func (s *coldBenchSource) JournalRangeReader() io.ReaderAt      { return s.journal }

// BenchmarkColdClaimBatchEncode measures one publish batch, a claim whose
// bodies are cold (the inline budget is full), the reply encode and the ack.
func BenchmarkColdClaimBatchEncode(b *testing.B) {
	for _, shape := range []struct {
		name                 string
		count, size, perWire int
	}{{"1KiBx32", 32, 1 << 10, 32}, {"64KiBx16", 16, 64 << 10, 8}} {
		b.Run(shape.name, func(b *testing.B) {
			rng := rand.New(rand.NewPCG(1, 2))
			bodies := make([][]byte, shape.count)
			for i := range bodies {
				bodies[i] = make([]byte, shape.size)
				for j := range bodies[i] {
					bodies[i][j] = byte(rng.Uint32())
				}
			}
			m := &Machine{}
			send := func(c QueueCommand) QueueResponse {
				data, err := EncodeCommand(c)
				if err != nil {
					b.Fatal(err)
				}
				response, err := DecodeResponse(m.Apply(data))
				if err != nil {
					b.Fatal(err)
				}
				if err := response.Err(); err != nil {
					b.Fatal(err)
				}
				return response
			}
			inc := send(QueueCommand{Kind: DeclareQueue, Queue: "/cold-bench"}).Queue.Incarnation
			upgrade, err := EncodeUpgradeMachine(MachineVersionIndexed)
			if err != nil {
				b.Fatal(err)
			}
			m.Apply(upgrade)
			open := QueueCommand{Kind: OpenQueueSession, Queue: "/cold-bench", Incarnation: inc, Session: 1,
				Owner: "bench", Prefetch: 100, Consumer: true, Deadline: 10}
			send(open)
			m.state.inlineBytes = maxInlineBodyBytes
			var wires [][]byte
			var spans [][2]int64
			image := bytes.Repeat([]byte{0xee}, 777)
			for from := 0; from < len(bodies); from += shape.perWire {
				wire, err := EncodePublishBatch("/cold-bench", inc, bodies[from:from+shape.perWire])
				if err != nil {
					b.Fatal(err)
				}
				wires = append(wires, wire)
				spans = append(spans, [2]int64{int64(len(image)), int64(len(image) + len(wire))})
				image = append(image, wire...)
			}
			// Every op replays the same commands at the same offsets, so one file serves all of them.
			file, err := os.Create(filepath.Join(b.TempDir(), "journal"))
			if err != nil {
				b.Fatal(err)
			}
			defer file.Close()
			if _, err := file.Write(image); err != nil {
				b.Fatal(err)
			}
			journal := &coldBenchJournal{file: file}
			sequence := uint64(0)
			command := func(c QueueCommand) []byte {
				sequence++
				c.Queue, c.Incarnation, c.Session, c.Owner, c.Sequence = "/cold-bench", inc, 1, "bench", sequence
				data, err := EncodeCommand(c)
				if err != nil {
					b.Fatal(err)
				}
				return data
			}
			attempt := AttemptID(0)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for k, wire := range wires {
					source := &coldBenchSource{journal: journal, start: spans[k][0], end: spans[k][1]}
					if _, err := m.ApplyJournaled(wire, false, source); err != nil {
						b.Fatal(err)
					}
				}
				inline, encode, err := m.ApplyJournaledReply(command(QueueCommand{Kind: ClaimBatch,
					ClaimLimit: uint32(shape.count), ClaimBytes: MaxClaimBatchBytes}), true, nil)
				if err != nil {
					b.Fatal(err)
				}
				if encode != nil {
					if inline, err = encode(); err != nil {
						b.Fatal(err)
					}
				}
				if len(inline) < shape.count*shape.size {
					b.Fatalf("reply carries %d bytes, want at least %d", len(inline), shape.count*shape.size)
				}
				attempts := make([]AttemptID, shape.count)
				for j := range attempts {
					attempt++
					attempts[j] = attempt
				}
				if _, err := m.ApplyCommitted(command(QueueCommand{Kind: SettleBatch, Settlement: AckMessage, Attempts: attempts}), false); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(journal.reads.Load())/float64(b.N), "reads/op")
		})
	}
}
