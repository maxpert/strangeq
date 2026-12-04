package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

// dictHeader is a raw envelope header: exchange, no routing key, and a 14 byte content header
// that advertises bodySize bytes of payload.
func dictHeader(exchange string, bodySize int) []byte {
	h := []byte{clusterpayload.RawEnvelope, byte(len(exchange)), 0}
	h = binary.BigEndian.AppendUint32(h, 14)
	h = append(h, exchange...)
	h = binary.BigEndian.AppendUint16(h, 60)
	h = binary.BigEndian.AppendUint16(h, 0)
	h = binary.BigEndian.AppendUint64(h, uint64(bodySize))
	return binary.BigEndian.AppendUint16(h, 0)
}

// dictRecords is n records that share one header, with distinct bodies of bodyLen bytes.
func dictRecords(header []byte, n, bodyLen int, seed uint64) []PublishRecord {
	records := make([]PublishRecord, n)
	for i := range records {
		records[i] = PublishRecord{Prefix: header, Body: pattern(bodyLen, seed+uint64(i))}
	}
	return records
}

func envelopes(records []PublishRecord) [][]byte {
	out := make([][]byte, len(records))
	for i, r := range records {
		out[i] = concat(r.Prefix, r.Body)
	}
	return out
}

func claimedBodies(t *testing.T, reply []byte) [][]byte {
	t.Helper()
	response := mustDecode(t, reply)
	require.NoError(t, response.Err())
	var out [][]byte
	for _, d := range response.Deliveries {
		out = append(out, bytes.Clone(d.Body))
	}
	return out
}

func frameMeta(frame []byte) int { return int(binary.BigEndian.Uint32(frame[3:7])) }

func plainBatchBytes(frame []byte, records []PublishRecord) int {
	n := framePrefix + frameMeta(frame)
	for _, r := range records {
		n += publishBatchLengthBytes + len(r.Prefix) + len(r.Body)
	}
	return n
}

func TestIO8DictEncoderStoresEachHeaderOnce(t *testing.T) {
	a, b, once := dictHeader("a", 100), dictHeader("bb", 100), dictHeader("single", 100)
	records := append(dictRecords(a, 3, 100, 1), dictRecords(b, 2, 100, 10)...)
	records = append(records, PublishRecord{Prefix: once, Body: pattern(100, 20)})
	records = append(records, dictRecords(a, 2, 100, 30)...)
	frame, err := EncodePublishBatchRecords("jobs", 7, records)
	require.NoError(t, err)
	require.NotZero(t, frame[2]&flagHeaderDict)
	require.Equal(t, 1, bytes.Count(frame, a), "a header shared by five records is stored once")
	require.Equal(t, 1, bytes.Count(frame, b))
	require.Equal(t, 1, bytes.Count(frame, once), "a header used once stays in its record")

	command, err := DecodeCommand(frame)
	require.NoError(t, err)
	require.True(t, command.isHeaderDict())
	dict, rest, ok := parseBatchDict(command.Body)
	require.True(t, ok)
	require.Equal(t, 2, dict.n, "only the headers that repeat enter the dictionary")
	require.Equal(t, a, dict.header(0), "entries keep first-seen order")
	require.Equal(t, b, dict.header(1))
	require.Equal(t, len(command.Body)-len(rest), 1+2+len(a)+2+len(b))

	t.Run("no repeat, no flag", func(t *testing.T) {
		plain, err := EncodePublishBatchRecords("jobs", 7, []PublishRecord{{Prefix: a, Body: []byte{1}}, {Prefix: b, Body: []byte{2}}})
		require.NoError(t, err)
		require.Zero(t, plain[2]&flagHeaderDict)
	})
	t.Run("at most 16 entries", func(t *testing.T) {
		var many []PublishRecord
		for i := range 17 {
			header := dictHeader(fmt.Sprintf("ex-%02d", i), 8)
			many = append(many, PublishRecord{Prefix: header, Body: pattern(8, uint64(i))}, PublishRecord{Prefix: header, Body: pattern(8, uint64(i+50))})
		}
		frame, err := EncodePublishBatchRecords("jobs", 7, many)
		require.NoError(t, err)
		command, err := DecodeCommand(frame)
		require.NoError(t, err)
		require.True(t, command.isHeaderDict())
		dict, _, ok := parseBatchDict(command.Body)
		require.True(t, ok)
		require.Equal(t, maxDictEntries, dict.n)
		last := dictHeader("ex-16", 8)
		require.Equal(t, 2, bytes.Count(frame, last), "the 17th distinct header found no entry and stays in its records")
		require.Equal(t, 1, bytes.Count(frame, dictHeader("ex-00", 8)))
	})
	t.Run("packed batches have none", func(t *testing.T) {
		packed, version := clusterpayload.PackSmall(bytes.Repeat([]byte("ABCD"), 2048))
		require.NotNil(t, packed)
		header := make([]byte, 21)
		header[0] = version
		binary.BigEndian.PutUint32(header[3:7], 14)
		out := append(dictRecords(a, 2, 50, 1), PublishRecord{Prefix: header, Body: packed, Packed: true})
		frame, err := EncodePublishBatchRecords("jobs", 7, out)
		require.NoError(t, err)
		require.Zero(t, frame[2]&flagHeaderDict)
	})
}

func TestIO8DictNeverLargerThanPlain(t *testing.T) {
	headers := [][]byte{
		dictHeader("", 3), // 21 B
		make7ByteHeader(), // the smallest header the dictionary takes
		dictHeader(string(bytes.Repeat([]byte("x"), 200)), 3), // long exchange
	}
	for _, header := range headers {
		for count := 2; count <= MaxPublishBatchMessages; count += 7 {
			for _, bodyLen := range []int{1, 3, 500} {
				records := dictRecords(header, count, bodyLen, uint64(count))
				frame, err := EncodePublishBatchRecords("jobs", 7, records)
				require.NoError(t, err)
				require.LessOrEqual(t, len(frame), plainBatchBytes(frame, records), "header %d B, %d records of %d B", len(header), count, bodyLen)
				require.NotZero(t, frame[2]&flagHeaderDict)
			}
		}
	}
	// A mix: some records can't be headed, and no entry is used twice in one of the batches.
	mixed := []PublishRecord{
		{Prefix: headers[0], Body: []byte{1}}, {Prefix: headers[0], Body: nil}, {Prefix: headers[1], Body: []byte{2}},
		{Body: []byte("whole envelope")}, {Prefix: headers[0], Body: []byte{3}},
	}
	frame, err := EncodePublishBatchRecords("jobs", 7, mixed)
	require.NoError(t, err)
	require.LessOrEqual(t, len(frame), plainBatchBytes(frame, mixed))
}

func make7ByteHeader() []byte {
	h := []byte{clusterpayload.RawEnvelope, 0, 0, 0, 0, 0, 0}
	return h
}

func TestIO8DictOwnedBatchExactSize(t *testing.T) {
	header := dictHeader("", 64)
	records := dictRecords(header, 12, 64, 5)
	for _, tag := range []PublishTag{{}, {ID: EnqueuerID{1, 2}, Seq: 1, T: 5}} {
		plain, err := EncodeTaggedPublishBatchRecords("jobs", 7, records, tag)
		require.NoError(t, err)
		require.NotZero(t, plain[2]&flagHeaderDict)
		owned, err := EncodeOwnedTaggedPublishBatchRecords("jobs", 7, records, tag)
		require.NoError(t, err, "Adopt refuses len != cap")
		require.Equal(t, plain, owned.Command())
		require.Equal(t, len(plain), cap(owned.Command()))
		allocs := testing.AllocsPerRun(50, func() {
			if _, err := EncodeTaggedPublishBatchRecords("jobs", 7, records, tag); err != nil {
				t.Fatal(err)
			}
		})
		require.EqualValues(t, 1, allocs, "the dictionary plan lives on the stack: the frame is the only allocation")
	}
}

// dictBody builds the body of a forged dictionary batch: section and records as written.
type dictForge struct {
	headers [][]byte
	records []struct {
		index int
		size  uint32
		bytes []byte
	}
}

func (f *dictForge) record(index int, stored []byte) *dictForge {
	f.records = append(f.records, struct {
		index int
		size  uint32
		bytes []byte
	}{index, uint32(len(stored)), stored})
	return f
}

func (f *dictForge) body(countByte int) []byte {
	out := []byte{byte(countByte)}
	for _, h := range f.headers {
		out = binary.BigEndian.AppendUint16(out, uint16(len(h)))
		out = append(out, h...)
	}
	for _, r := range f.records {
		out = binary.BigEndian.AppendUint32(out, uint32(r.index)<<dictIndexShift|r.size)
		out = append(out, r.bytes...)
	}
	return out
}

func forgedDictFrame(t *testing.T, body []byte, flags byte) []byte {
	t.Helper()
	command := QueueCommand{Kind: PublishBatch, Queue: "jobs", Incarnation: 7}
	frame, err := commandFrame(&command, flags, len(body), nil)
	require.NoError(t, err)
	return append(frame, body...)
}

func TestIO8DictValidationRefuses(t *testing.T) {
	h := dictHeader("", 4)
	forge := func() *dictForge {
		f := &dictForge{headers: [][]byte{h}}
		return f.record(1, []byte{1, 2, 3, 4}).record(1, []byte{5, 6, 7, 8})
	}
	accept := func(t *testing.T, frame []byte) {
		t.Helper()
		_, err := DecodeCommand(frame)
		require.NoError(t, err)
	}
	refuse := func(t *testing.T, frame []byte) {
		t.Helper()
		_, err := DecodeCommand(frame)
		require.ErrorIs(t, err, ErrInvalidCommand)
	}
	accept(t, forgedDictFrame(t, forge().body(1), flagHeaderDict))

	t.Run("idx above n", func(t *testing.T) {
		refuse(t, forgedDictFrame(t, forge().record(2, []byte{9}).body(1), flagHeaderDict))
	})
	t.Run("partial header", func(t *testing.T) {
		f := forge()
		f.headers = [][]byte{h[:len(h)-1]}
		refuse(t, forgedDictFrame(t, f.body(1), flagHeaderDict))
	})
	t.Run("header that declares more than it holds", func(t *testing.T) {
		long := bytes.Clone(h)
		binary.BigEndian.PutUint32(long[3:7], 15)
		f := forge()
		f.headers = [][]byte{long}
		refuse(t, forgedDictFrame(t, f.body(1), flagHeaderDict))
	})
	t.Run("header shorter than 7 or longer than 4096", func(t *testing.T) {
		f := forge()
		f.headers = [][]byte{h[:6]}
		refuse(t, forgedDictFrame(t, f.body(1), flagHeaderDict))
		big := dictHeader(string(bytes.Repeat([]byte("e"), 255)), 4)
		f.headers = [][]byte{append(big, make([]byte, 4096)...)}
		refuse(t, forgedDictFrame(t, f.body(1), flagHeaderDict))
	})
	t.Run("not a raw envelope", func(t *testing.T) {
		other := bytes.Clone(h)
		other[0] = clusterpayload.PackedEnvelope
		f := forge()
		f.headers = [][]byte{other}
		refuse(t, forgedDictFrame(t, f.body(1), flagHeaderDict))
	})
	t.Run("headed record of 32 KiB", func(t *testing.T) {
		big := &dictForge{headers: [][]byte{h}}
		big.record(1, make([]byte, minJournalBodyBytes-len(h))).record(1, []byte{1})
		refuse(t, forgedDictFrame(t, big.body(1), flagHeaderDict))
		fits := &dictForge{headers: [][]byte{h}}
		fits.record(1, make([]byte, minJournalBodyBytes-len(h)-1)).record(1, []byte{1})
		accept(t, forgedDictFrame(t, fits.body(1), flagHeaderDict))
	})
	t.Run("headed stored size 0", func(t *testing.T) {
		zero := &dictForge{headers: [][]byte{h}}
		zero.record(1, nil).record(1, []byte{1})
		refuse(t, forgedDictFrame(t, zero.body(1), flagHeaderDict))
	})
	t.Run("n is 0 or above 16", func(t *testing.T) {
		refuse(t, forgedDictFrame(t, (&dictForge{}).record(0, []byte{1}).record(0, []byte{2}).body(0), flagHeaderDict))
		f := &dictForge{}
		for range 17 {
			f.headers = append(f.headers, h)
		}
		f.record(1, []byte{1}).record(1, []byte{2})
		refuse(t, forgedDictFrame(t, f.body(17), flagHeaderDict))
		f.headers = f.headers[:16]
		accept(t, forgedDictFrame(t, f.body(16), flagHeaderDict))
	})
	t.Run("section cut short", func(t *testing.T) {
		body := forge().body(1)
		refuse(t, forgedDictFrame(t, body[:1], flagHeaderDict))
		refuse(t, forgedDictFrame(t, body[:3], flagHeaderDict))
		refuse(t, forgedDictFrame(t, body[:1+2+len(h)-1], flagHeaderDict))
		refuse(t, forgedDictFrame(t, nil, flagHeaderDict))
	})
	t.Run("record counts and sizes", func(t *testing.T) {
		none := &dictForge{headers: [][]byte{h}}
		refuse(t, forgedDictFrame(t, none.body(1), flagHeaderDict))
		one := &dictForge{headers: [][]byte{h}}
		accept(t, forgedDictFrame(t, one.record(1, []byte{1}).body(1), flagHeaderDict))
		many := &dictForge{headers: [][]byte{h}}
		for range MaxPublishBatchMessages + 1 {
			many.record(1, []byte{1})
		}
		refuse(t, forgedDictFrame(t, many.body(1), flagHeaderDict))
		over := forge().body(1)
		binary.BigEndian.PutUint32(over[1+2+len(h):], uint32(1)<<dictIndexShift|1000)
		refuse(t, forgedDictFrame(t, over, flagHeaderDict))
	})
	t.Run("logical batch bytes above the cap", func(t *testing.T) {
		// 40 whole envelopes of 30000 B plus headed ones: 1.2 MB logical, 0.3 MB on the wire.
		f := &dictForge{headers: [][]byte{h}}
		for range MaxPublishBatchMessages {
			f.record(1, make([]byte, 20000))
		}
		refuse(t, forgedDictFrame(t, f.body(1), flagHeaderDict))
	})
	t.Run("flag placement", func(t *testing.T) {
		body := forge().body(1)
		refuse(t, forgedDictFrame(t, body, flagHeaderDict|flagPacked))
		refuse(t, forgedDictFrame(t, body, flagHeaderDict|flagSmallPacked))
		command := QueueCommand{Kind: PublishMessage, Queue: "jobs"}
		frame, err := commandFrame(&command, flagHeaderDict, len(body), nil)
		require.NoError(t, err)
		refuse(t, append(frame, body...))
		// Without the flag the same bytes are a plain batch whose first record is garbage.
		_, err = DecodeCommand(forgedDictFrame(t, body, 0))
		require.ErrorIs(t, err, ErrInvalidCommand)
	})
}

func TestIO8DictEmptyBodyDeliversEnvelope(t *testing.T) {
	header := dictHeader("", 0)
	records := dictRecords(header, 4, 30, 1)
	records[1].Body = nil
	frame, err := EncodePublishBatchRecords("jobs", 7, records)
	require.NoError(t, err)
	command, err := DecodeCommand(frame)
	require.NoError(t, err)
	dict, rest, _ := parseBatchDict(command.Body)
	for i := 0; len(rest) > 0; i++ {
		index, size := dict.word(binary.BigEndian.Uint32(rest))
		require.Equal(t, i != 1, index != 0, "record %d: the empty body stays a whole envelope", i)
		rest = rest[publishBatchLengthBytes+int(size):]
	}
	f := newDictFix(t, false)
	f.publish(records)
	require.Equal(t, envelopes(records), f.claim(4))
}

func TestIO8DictNilSourceDeliversEnvelope(t *testing.T) {
	header := dictHeader("nil", 40)
	records := dictRecords(header, 5, 40, 3)
	f := newDictFix(t, false)
	wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
	require.NoError(t, err)
	_, err = f.m.ApplyCommitted(wire, false)
	require.NoError(t, err)
	ready := f.m.state.Queues[queueName].Ready
	require.Len(t, ready, 5)
	for i, message := range ready {
		require.Nil(t, message.cold, "a machine with no journal keeps the envelope inline")
		require.EqualValues(t, len(header), message.Head)
		require.Equal(t, concat(header, records[i].Body), message.Body)
	}
	require.EqualValues(t, 5*(len(header)+40), f.m.state.unrefBytes)
	require.EqualValues(t, 5, f.m.state.headed)
	require.Equal(t, envelopes(records), f.claim(5))
	stats := f.m.QueueStats()
	require.EqualValues(t, 1, stats.DictBatches)
	require.EqualValues(t, 5, stats.DictHeadedRecords)
}

// dictFix is a queue on a journaled machine: every published command is its own span of j.
type dictFix struct {
	t    *testing.T
	m    *Machine
	j    *fakeJournal
	inc  QueueID
	seq  uint64
	cold bool
}

func newDictFix(t *testing.T, cold bool) *dictFix {
	t.Helper()
	f := &dictFix{t: t, m: &Machine{}, j: &fakeJournal{}, cold: cold}
	declared := apply(t, f.m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	f.inc = declared.Queue.Incarnation
	open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: f.inc, Session: 1,
		Owner: coldOwner, Prefetch: 1000, Consumer: true, Deadline: 10}
	require.NoError(t, apply(t, f.m, open).Err())
	if cold {
		f.m.state.inlineBytes = maxInlineBodyBytes
	}
	return f
}

func (f *dictFix) publish(records []PublishRecord) {
	f.t.Helper()
	wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
	require.NoError(f.t, err)
	f.publishWire(wire)
}

func (f *dictFix) publishWire(wire []byte) {
	f.t.Helper()
	_, err := f.m.ApplyJournaled(wire, false, f.j.source(wire))
	require.NoError(f.t, err)
}

func (f *dictFix) cmd(c QueueCommand) []byte {
	f.t.Helper()
	f.seq++
	c.Queue, c.Incarnation, c.Session, c.Owner, c.Sequence = queueName, f.inc, 1, coldOwner, f.seq
	data, err := EncodeCommand(c)
	require.NoError(f.t, err)
	return data
}

// claimOn claims up to limit messages on m, which may be a restored twin of f.m.
func (f *dictFix) claimOn(m *Machine, limit uint32) [][]byte {
	f.t.Helper()
	inline, encode, err := m.ApplyJournaledReply(f.cmd(QueueCommand{Kind: ClaimBatch, ClaimLimit: limit, ClaimBytes: MaxClaimBatchBytes}), true, nil)
	require.NoError(f.t, err)
	if encode != nil {
		inline, err = encode()
		require.NoError(f.t, err)
	}
	return claimedBodies(f.t, inline)
}

func (f *dictFix) claim(limit uint32) [][]byte { return f.claimOn(f.m, limit) }

func TestIO8DictDeliversFullEnvelope(t *testing.T) {
	header := dictHeader("deliver", 700)
	records := append(dictRecords(header, 6, 700, 1), PublishRecord{Prefix: dictHeader("lone", 5), Body: pattern(5, 99)})
	records = append(records, dictRecords(header, 2, 700, 40)...)

	t.Run("inline cache", func(t *testing.T) {
		f := newDictFix(t, false)
		f.publish(records)
		for _, message := range f.m.state.Queues[queueName].Ready {
			require.True(t, message.inline)
		}
		require.Equal(t, envelopes(records), f.claim(32))
	})
	t.Run("cold", func(t *testing.T) {
		f := newDictFix(t, true)
		f.publish(records)
		ready := f.m.state.Queues[queueName].Ready
		headed := 0
		for _, message := range ready {
			require.False(t, message.inline)
			if message.Head != 0 {
				headed++
				require.NotNil(t, message.cold.head)
				require.EqualValues(t, message.Head, message.cold.head.size)
				require.Equal(t, int(message.Head)+message.cold.stored(), message.cold.size)
			}
		}
		require.Equal(t, 8, headed, "the lone header is stored whole")
		require.Equal(t, envelopes(records), f.claim(32))
		require.EqualValues(t, 8, f.m.QueueStats().DictHeadedRecords)
	})
	t.Run("coalesced run", func(t *testing.T) {
		f := newColdFix(t)
		wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
		require.NoError(t, err)
		f.publishWire(wire, f.node.append(wire, 0))
		before := f.node.calls.Load()
		reply := f.mustRun(f.claim(32))
		require.Equal(t, envelopes(records), claimedBodies(t, reply.got))
		require.EqualValues(t, 1, f.node.calls.Load()-before, "a live batch reads in one run")
	})
	for _, cold := range []bool{false, true} {
		t.Run(fmt.Sprint("dead-letter ref move of a headed source, cold=", cold), func(t *testing.T) {
			testDictRefMove(t, cold)
		})
	}
}

func testDictRefMove(t *testing.T, cold bool) {
	{
		f := newSpliceFix(t, spliceOpts{})
		if cold {
			f.m.state.inlineBytes = maxInlineBodyBytes
		}
		f.declare(spliceDLQ, false)
		sources := dictRecords(dictHeader("", 300), 4, 300, 7)
		wire, err := EncodePublishBatchRecords(queueName, f.inc[queueName], sources)
		require.NoError(t, err)
		f.publishWire(wire, nil)
		ids := f.reject(queueName, 4)
		for _, id := range ids {
			f.plan(id, spliceDLQ)
		}
		src := f.m.state.DeadLetters[ids[0]].Message
		require.NotZero(t, src.Head)
		require.NotNil(t, src.cold.head)

		prefix := refPrefix(clusterpayload.RawEnvelope, 60, 300, 3)
		// The header's size field agrees with each skip, so only the skip == Head rule can refuse these.
		for _, skip := range []int{int(src.Head) + 1, int(src.Head) - 1, 7, int(src.Head) + 100} {
			wrongPrefix := refPrefix(clusterpayload.RawEnvelope, 60, uint64(len(concat(sources[0].Prefix, sources[0].Body))-skip), 3)
			wrong := f.moveRefs(spliceDLQ, DeadLetterRefRecord{Move: ids[0], Skip: uint32(skip), Prefix: wrongPrefix})
			require.Equal(t, errorsToCode[ErrInvalidCommand], wrong.Code, "skip %d must equal Head %d", skip, src.Head)
		}
		require.Empty(t, f.ready(spliceDLQ))

		for i, id := range ids[:3] {
			moved := f.moveRefs(spliceDLQ, DeadLetterRefRecord{Move: id, Skip: uint32(src.Head), Prefix: prefix})
			require.NoError(t, moved.Err(), "move %d", i)
		}
		for i, message := range f.ready(spliceDLQ) {
			require.Zero(t, message.Head, "a move drops the head")
			require.Nil(t, message.cold.head)
			got, err := deliveredBytes(message)
			require.NoError(t, err)
			require.Equal(t, concat(prefix, sources[i].Body), got, "prefix then the stored bytes")
		}
	}
}

// claimResponse claims on m, which may be a restored twin of f.m, and encodes the reply.
func (f *dictFix) claimResponse(m *Machine, limit uint32) QueueResponse {
	f.t.Helper()
	inline, encode, err := m.ApplyJournaledReply(f.cmd(QueueCommand{Kind: ClaimBatch, ClaimLimit: limit, ClaimBytes: MaxClaimBatchBytes}), true, nil)
	require.NoError(f.t, err)
	if encode != nil {
		inline, err = encode()
		require.NoError(f.t, err)
	}
	response := mustDecode(f.t, inline)
	require.NoError(f.t, response.Err())
	return response
}

func (f *dictFix) settle(m *Machine, kind QueueCommandKind, attempt AttemptID) {
	f.t.Helper()
	c := QueueCommand{Kind: kind, Attempt: attempt}
	if kind == DropMessage {
		c.RejectedAt = deadLetterTestTime
	}
	reply := mustDecode(f.t, m.Apply(f.cmd(c)))
	require.NoError(f.t, reply.Err())
}

// recordFlags lists the flag byte of each record of the first page of a ref snapshot that holds only
// ready messages: a delta, the flags, and a head length when a record carries its own head.
func recordFlags(t *testing.T, state []byte, count int) []byte {
	t.Helper()
	hdrLen, n := binary.Uvarint(state[1:])
	page := state[1+n+int(hdrLen)+refPageHeader:]
	var flags []byte
	for range count {
		_, n := binary.Varint(page)
		page = page[n:]
		flag := page[0]
		page = page[1:]
		if flag&recHeaded != 0 && flag&recHeadRepeat == 0 {
			_, n := binary.Uvarint(page)
			page = page[n:]
		}
		flags = append(flags, flag)
	}
	return flags
}

func TestIO8DictSnapshotRepeatFlag(t *testing.T) {
	a, b := dictHeader("a", 80), dictHeader("b", 80)
	records := append(dictRecords(a, 3, 80, 1), dictRecords(b, 2, 80, 20)...)
	f := newDictFix(t, true)
	f.publish(records)
	state, refs := capture(t, f.m)
	require.Len(t, refs, 5+2, "one ref per body and one per header, not per message")
	headed := byte(recHeaded)
	require.Equal(t, []byte{headed, headed | recHeadRepeat, headed | recHeadRepeat, headed, headed | recHeadRepeat},
		recordFlags(t, state, 5))

	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, f.j.spanHolds()))
	ready := restored.state.Queues[queueName].Ready
	require.Len(t, ready, 5)
	require.Same(t, ready[0].cold.head, ready[1].cold.head)
	require.Same(t, ready[0].cold.head, ready[2].cold.head)
	require.NotSame(t, ready[0].cold.head, ready[3].cold.head)
	require.Same(t, ready[3].cold.head, ready[4].cold.head)
	require.Len(t, journalHolds(restored), 1, "the whole batch is one span")
	for _, holds := range journalHolds(restored) {
		require.Equal(t, 5+2, holds, "one hold per body and one per live head")
	}
	require.EqualValues(t, 5, restored.state.headed)
	require.Equal(t, envelopes(records), f.claimOn(restored, 32))
	require.Equal(t, f.m.EstimatedSnapshotBytes(), restored.EstimatedSnapshotBytes())
}

func TestIO8DictSnapshotRepeatNeverStartsAPage(t *testing.T) {
	head := &journalHead{start: 1, spanLen: 499, refs: 1, held: true, rel: 10, crc: 5, size: 21}
	message := messageState{ID: 2, Head: 21, cold: &journalBody{
		head: head, held: true, size: 30, ref: clusterproposal.BodyRef{SpanStart: 1, SpanEnd: 500, Offset: 40, Size: 9, CRC: 7},
	}}
	t.Run("encoder", func(t *testing.T) {
		mid := refEncoder{prevHead: head, page: make([]byte, 10), prevID: 1}
		require.NoError(t, mid.record(message, 0))
		require.Len(t, mid.refs, 1)
		require.NotZero(t, mid.page[10+1]&recHeadRepeat, "inside a page the record repeats the head")

		full := refEncoder{prevHead: head, page: make([]byte, refPageBytes-1), prevID: 1}
		require.NoError(t, full.record(message, 0))
		require.Len(t, full.refs, 2, "the record opens the next page and carries its own head ref")
		require.Zero(t, full.page[1]&recHeadRepeat)
		require.NotZero(t, full.page[1]&recHeaded)
		require.Equal(t, head.ref(), full.refs[1])
		require.Len(t, full.pages, refPageHeader+refPageBytes-1, "the filler became a page of its own")
	})
	t.Run("decoder", func(t *testing.T) {
		page := binary.AppendVarint(nil, 1)
		page = append(page, recHeaded|recHeadRepeat)
		pages := binary.LittleEndian.AppendUint32(nil, uint32(len(page)))
		pages = binary.LittleEndian.AppendUint32(pages, crc32.Checksum(page, journalBodyChecksum))
		pages = append(pages, page...)
		j := &fakeJournal{data: make([]byte, 600)}
		d := &refDecoder{pages: pages, state: &machineState{holds: j.spanHolds()},
			refs: []clusterproposal.BodyRef{{SpanStart: 0, SpanEnd: 500, Offset: 40, Size: 9, CRC: 7}}}
		_, _, err := d.message(0, false, 0)
		require.ErrorIs(t, err, errInvalidRefSnapshot)
		require.ErrorContains(t, err, "head repeat")
	})
}

func TestIO8DictSnapshotWorstCaseSize(t *testing.T) {
	// Distinct 4 KiB heads, so no record repeats: the worst the format has.
	f := newDictFix(t, true)
	const batches = 40
	for i := range batches {
		f.publish(dictRecords(bigPrefixVaried(4096, uint64(i)), 2, 50, uint64(i)))
	}
	state, refs := capture(t, f.m)
	require.Len(t, refs, 3*batches, "a batch of two shares its head: two body refs and one head ref")
	require.LessOrEqual(t, uint64(len(state)), f.m.EstimatedSnapshotBytes())

	// Headed messages whose bytes are inline (no journal): the header is part of the stored body.
	inline := newDictFix(t, false)
	for i := range batches {
		wire, err := EncodePublishBatchRecords(queueName, inline.inc, dictRecords(bigPrefixVaried(4096, uint64(i)), 2, 50, uint64(i)))
		require.NoError(t, err)
		_, err = inline.m.ApplyCommitted(wire, false)
		require.NoError(t, err)
	}
	state, refs = capture(t, inline.m)
	require.Empty(t, refs)
	require.LessOrEqual(t, uint64(len(state)), inline.m.EstimatedSnapshotBytes())
	require.Greater(t, len(state), 2*batches*4096, "the inline snapshot carries every header")

	// A headed record costs snapshotHeadedBytes in the estimate over the same record without a head.
	plain, headed := &Machine{}, &Machine{}
	for _, m := range []*Machine{plain, headed} {
		require.NoError(t, apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName}).Err())
	}
	records := dictRecords(dictHeader("", 30), 10, 30, 1)
	wire, err := EncodePublishBatchRecords(queueName, 1, records)
	require.NoError(t, err)
	_, err = headed.ApplyCommitted(wire, false)
	require.NoError(t, err)
	_, err = plain.ApplyCommitted(append([]byte{}, wire...), false)
	require.NoError(t, err)
	plain.state.headed = 0
	require.EqualValues(t, 10*snapshotHeadedBytes, headed.EstimatedSnapshotBytes()-plain.EstimatedSnapshotBytes())
}

// A head that no other message shares is a ref of its own, so the estimate charges every headed
// message for one.
func TestIO8DictSnapshotEstimateCountsHeadRefs(t *testing.T) {
	f := newDictFix(t, true)
	const batches = 20
	for i := range batches {
		f.publish(dictRecords(bigPrefixVaried(300, uint64(i)), 2, 50, uint64(i)))
	}
	_, refs := capture(t, f.m)
	headRefs := uint64(len(refs)) - f.m.state.messages
	require.EqualValues(t, batches, headRefs)
	with := f.m.EstimatedSnapshotBytes()
	headed := f.m.state.headed
	f.m.state.headed = 0
	without := f.m.EstimatedSnapshotBytes()
	f.m.state.headed = headed
	require.GreaterOrEqual(t, with-without, headRefs*refSnapshotMessageBytes)
}

// bigPrefixVaried is a valid n byte raw header that differs with seed.
func bigPrefixVaried(n int, seed uint64) []byte {
	out := bigPrefix(n)
	binary.BigEndian.PutUint64(out[n-8:], seed+1)
	return out
}

func TestIO8DictCRCCoversHeadAndBody(t *testing.T) {
	header := dictHeader("crc", 200)
	records := dictRecords(header, 3, 200, 1)
	t.Run("ranged run", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			target []byte
			want   string
		}{
			{"stored header byte", header, "header checksum"},
			{"body byte", records[1].Body, "body checksum"},
		} {
			f := newColdFix(t)
			wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
			require.NoError(t, err)
			f.publishWire(wire, f.node.append(wire, 0))
			at := bytes.Index(f.node.data, tc.target)
			require.Positive(t, at)
			f.node.data[at+len(tc.target)/2] ^= 0x40
			r := f.run(f.claim(3))
			require.ErrorContains(t, r.err, tc.want, tc.name)
		}
	})
	t.Run("single reads", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			target []byte
			want   string
		}{
			{"stored header byte", header, "header checksum"},
			{"body byte", records[2].Body, "body checksum"},
		} {
			f := newDictFix(t, true)
			f.publish(records)
			at := bytes.Index(f.j.data, tc.target)
			require.Positive(t, at)
			f.j.data[at] ^= 0x01
			// spanSource reads from its own copy of the wire, so damage that copy too.
			state, refs := capture(t, f.m)
			restored := &Machine{}
			require.NoError(t, restored.RestoreRefs(state, refs, f.j.spanHolds()))
			inline, encode, err := restored.ApplyJournaledReply(f.cmd(QueueCommand{Kind: ClaimBatch, ClaimLimit: 3, ClaimBytes: MaxClaimBatchBytes}), true, nil)
			require.NoError(t, err)
			require.Nil(t, inline)
			_, err = encode()
			require.ErrorContains(t, err, tc.want, tc.name)
		}
	})
}

// countingJournal wraps the readers a restore retains and counts their ReadAt calls.
type countingJournal struct {
	*fakeJournal
	reads atomic.Int64
}

type countedReader struct {
	io.ReaderAt
	reads *atomic.Int64
}

func (r countedReader) ReadAt(p []byte, off int64) (int, error) {
	r.reads.Add(1)
	return r.ReaderAt.ReadAt(p, off)
}

func (c *countingJournal) retain(start, end int64) (io.ReaderAt, func(), error) {
	reader, release, err := c.fakeJournal.retain(start, end)
	return countedReader{reader, &c.reads}, release, err
}

func TestIO8DictColdReadCount(t *testing.T) {
	header := dictHeader("count", 1000)
	t.Run("32 from one live batch", func(t *testing.T) {
		f := newColdFix(t)
		records := dictRecords(header, 32, 1000, 1)
		wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
		require.NoError(t, err)
		f.publishWire(wire, f.node.append(wire, 0))
		before := f.node.calls.Load()
		r := f.mustRun(f.claim(32))
		require.Equal(t, envelopes(records), claimedBodies(t, r.got))
		require.EqualValues(t, 1, f.node.calls.Load()-before)
		require.LessOrEqual(t, f.node.bytes.Load(), int64(len(wire))+777, "no body or header is read twice")
	})
	t.Run("32 from two adjacent batches", func(t *testing.T) {
		f := newColdFix(t)
		first, second := dictRecords(header, 16, 1000, 1), dictRecords(dictHeader("other", 1000), 16, 1000, 50)
		for _, records := range [][]PublishRecord{first, second} {
			wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
			require.NoError(t, err)
			f.publishWire(wire, f.node.append(wire, 0))
		}
		before := f.node.calls.Load()
		r := f.mustRun(f.claim(32))
		require.Equal(t, append(envelopes(first), envelopes(second)...), claimedBodies(t, r.got))
		require.EqualValues(t, 1, f.node.calls.Load()-before)
	})
	t.Run("restored reader with one shared head", func(t *testing.T) {
		f := newDictFix(t, true)
		records := dictRecords(header, 32, 1000, 1)
		f.publish(records)
		state, refs := capture(t, f.m)
		counting := &countingJournal{fakeJournal: f.j}
		restored := &Machine{}
		require.NoError(t, restored.RestoreRefs(state, refs, holdsFrom(counting.retain)))
		counting.reads.Store(0)
		require.Equal(t, envelopes(records), f.claimOn(restored, 32))
		require.EqualValues(t, 33, counting.reads.Load(), "one header read plus 32 bodies, not 64")
	})
}

func TestIO8DictRangeArithmetic(t *testing.T) {
	f := newColdFix(t)
	h1 := dictHeader("one", 100)
	var records []PublishRecord
	records = append(records, dictRecords(h1, 3, 100, 1)...)
	records = append(records, PublishRecord{Body: pattern(333, 9)})
	records = append(records, dictRecords(h1, 2, 400, 30)...)
	records = append(records, PublishRecord{Prefix: dictHeader("z", 5), Body: pattern(5, 31)})
	wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
	require.NoError(t, err)
	f.publishWire(wire, f.node.append(wire, 5))
	f.publishWire(wire, f.node.append(wire, 5))
	before := f.node.calls.Load()
	r := f.mustRun(f.claim(16))
	require.Equal(t, append(envelopes(records), envelopes(records)...), claimedBodies(t, r.got))
	require.EqualValues(t, 1, f.node.calls.Load()-before, "every checksum passed on the run: no fallback read")

	// A second dictionary entry sits ahead of the records the first entry's run has passed, so the
	// plan starts a new run there. The reply is still exact, and each range is read once per run.
	g := newColdFix(t)
	two := append(dictRecords(h1, 2, 100, 1), dictRecords(dictHeader("two", 100), 2, 100, 5)...)
	wire, err = EncodePublishBatchRecords(queueName, g.inc, two)
	require.NoError(t, err)
	g.publishWire(wire, g.node.append(wire, 0))
	before = g.node.calls.Load()
	r = g.mustRun(g.claim(4))
	require.Equal(t, envelopes(two), claimedBodies(t, r.got))
	require.EqualValues(t, 2, g.node.calls.Load()-before)

	// Two batches further apart than a run bridges read twice, and stay exact.
	h := newColdFix(t)
	one, later := dictRecords(h1, 4, 100, 1), dictRecords(h1, 4, 100, 7)
	for i, records := range [][]PublishRecord{one, later} {
		wire, err := EncodePublishBatchRecords(queueName, h.inc, records)
		require.NoError(t, err)
		h.publishWire(wire, h.node.append(wire, i*(maxColdRunGap+1)))
	}
	before = h.node.calls.Load()
	r = h.mustRun(h.claim(8))
	require.Equal(t, append(envelopes(one), envelopes(later)...), claimedBodies(t, r.got))
	require.EqualValues(t, 2, h.node.calls.Load()-before)
}

// newestClaim plans the cold reads of the first n ready messages the way a claim reply does.
func planOf(t *testing.T, m *Machine, n int) (*coldReadPlan, []byte) {
	t.Helper()
	ready := m.state.Queues[queueName].Ready[:n]
	size := 0
	for _, message := range ready {
		size += message.delivery(1).bodySize() + claimBatchRecordBytes
	}
	plan := &coldReadPlan{}
	frame := make([]byte, 0, size)
	for i, message := range ready {
		frame = message.delivery(AttemptID(i+1)).appendPlannedRecord(frame, plan)
	}
	require.NoError(t, plan.fill(frame))
	return plan, frame
}

func recordBodies(t *testing.T, frame []byte, n int) [][]byte {
	t.Helper()
	var out [][]byte
	for range n {
		size := int(binary.BigEndian.Uint32(frame[17:21]))
		out = append(out, bytes.Clone(frame[claimBatchRecordBytes:claimBatchRecordBytes+size]))
		frame = frame[claimBatchRecordBytes+size:]
	}
	return out
}

func TestIO8DictColdPlanDistinctHeads(t *testing.T) {
	t.Run("32 distinct heads", func(t *testing.T) {
		f := newColdFix(t)
		var firsts, seconds []PublishRecord
		for i := range MaxClaimBatchMessages {
			records := dictRecords(dictHeader(fmt.Sprintf("head-%02d", i), 300), 2, 300, uint64(10*i))
			wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
			require.NoError(t, err)
			f.publishWire(wire, f.node.append(wire, 0))
			firsts, seconds = append(firsts, records[0]), append(seconds, records[1])
		}
		// Put the first record of every batch ahead of the seconds, so one claim of 32 takes 32 heads.
		q := f.m.state.Queues[queueName]
		var reordered []messageState
		for i := range MaxClaimBatchMessages {
			reordered = append(reordered, q.Ready[2*i])
		}
		for i := range MaxClaimBatchMessages {
			reordered = append(reordered, q.Ready[2*i+1])
		}
		q.Ready = reordered

		plan, frame := planOf(t, f.m, MaxClaimBatchMessages)
		require.NoError(t, plan.err)
		require.Equal(t, 2*MaxClaimBatchMessages, plan.n, "a head range and a stored range for each message")
		require.Zero(t, plan.nc)
		require.Equal(t, envelopes(firsts), recordBodies(t, frame, MaxClaimBatchMessages))

		inline, encode, err := f.m.ApplyJournaledReply(f.cmd(QueueCommand{Kind: ClaimBatch, ClaimLimit: 32, ClaimBytes: MaxClaimBatchBytes}), true, nil)
		require.NoError(t, err)
		require.Nil(t, inline)
		reply, err := encode()
		require.NoError(t, err)
		require.Equal(t, envelopes(firsts), claimedBodies(t, reply))
		_ = seconds
	})
	t.Run("32 messages share one head", func(t *testing.T) {
		f := newColdFix(t)
		records := dictRecords(dictHeader("shared", 300), 32, 300, 1)
		wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
		require.NoError(t, err)
		f.publishWire(wire, f.node.append(wire, 0))
		plan, frame := planOf(t, f.m, 32)
		require.NoError(t, plan.err)
		require.Equal(t, 33, plan.n, "one head read and 32 stored ranges")
		require.Equal(t, 31, plan.nc, "the head is copied into the other 31 slots")
		require.Equal(t, envelopes(records), recordBodies(t, frame, 32))
	})
	t.Run("a full plan is an error, not a panic", func(t *testing.T) {
		f := newColdFix(t)
		wire, err := EncodePublishBatchRecords(queueName, f.inc, dictRecords(dictHeader("full", 3), 2, 3, 1))
		require.NoError(t, err)
		f.publishWire(wire, f.node.append(wire, 0))
		message := f.m.state.Queues[queueName].Ready[0]
		plan := &coldReadPlan{n: len(coldReadPlan{}.reads)}
		plan.add(0, message.cold)
		require.ErrorIs(t, plan.fill(make([]byte, message.cold.size)), errColdPlanFull)
	})
}

// resplit gives every ref its own span of a new journal, so that no head shares a span with a body.
func resplit(src *fakeJournal, refs []clusterproposal.BodyRef) (*fakeJournal, []clusterproposal.BodyRef) {
	dst := &fakeJournal{}
	out := make([]clusterproposal.BodyRef, len(refs))
	for i, ref := range refs {
		start := int64(len(dst.data))
		dst.data = append(dst.data, src.data[ref.SpanStart+int64(ref.Offset):ref.SpanStart+int64(ref.Offset)+int64(ref.Size)]...)
		out[i] = clusterproposal.BodyRef{SpanStart: start, SpanEnd: int64(len(dst.data)), Size: ref.Size, CRC: ref.CRC}
	}
	return dst, out
}

func TestIO8DictRestoreHeadAndBodyInDifferentSpans(t *testing.T) {
	a, b := dictHeader("alpha", 60), dictHeader("beta", 60)
	records := append(dictRecords(a, 4, 60, 1), dictRecords(b, 3, 60, 10)...)
	f := newDictFix(t, true)
	f.publish(records)
	state, refs := capture(t, f.m)
	require.Len(t, refs, 7+2)
	split, refs := resplit(f.j, refs)

	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, split.spanHolds()))
	require.Greater(t, restored.HeadLeaseSplits(), 0, "every head sits in a span of its own")
	require.Len(t, journalHolds(restored), 7+2, "one span per ref")
	ready := restored.state.Queues[queueName].Ready
	require.EqualValues(t, 4, ready[0].cold.head.refs, "four messages share the first head")
	require.EqualValues(t, 3, ready[4].cold.head.refs)
	for _, head := range []*journalHead{ready[0].cold.head, ready[4].cold.head} {
		ref := head.ref()
		require.Equal(t, 1, journalHolds(restored)[[2]int64{ref.SpanStart, ref.SpanEnd}], "a live head holds its own span once")
	}

	response := f.claimResponse(restored, 32)
	var got [][]byte
	for _, d := range response.Deliveries {
		got = append(got, d.Body)
	}
	require.Equal(t, envelopes(records), got)
	for _, d := range response.Deliveries {
		f.settle(restored, AckMessage, d.Attempt)
	}
	require.Empty(t, journalHolds(restored), "every head and body lease is gone after the acks")
	require.Zero(t, split.live())
}

func TestIO8DictHeadLeaseReleased(t *testing.T) {
	header := dictHeader("lease", 90)
	records := dictRecords(header, 3, 90, 1)
	headOf := func(m *Machine) *journalHead { return m.state.Queues[queueName].Ready[0].cold.head }

	for _, kind := range []QueueCommandKind{AckMessage, DropMessage} {
		t.Run(fmt.Sprint("settle ", kind), func(t *testing.T) {
			f := newDictFix(t, true)
			f.publish(records)
			require.Equal(t, 4, f.j.live(), "a hold per body and one for the live head")
			require.EqualValues(t, 3, headOf(f.m).refs, "the three messages share the head")
			require.Equal(t, map[[2]int64]int{{headOf(f.m).start, headOf(f.m).end()}: 3 + 1}, journalHolds(f.m))
			for _, d := range f.claimResponse(f.m, 3).Deliveries {
				f.settle(f.m, kind, d.Attempt)
			}
			require.Empty(t, journalHolds(f.m))
			require.Zero(t, f.j.live())
		})
	}
	t.Run("queue delete", func(t *testing.T) {
		f := newDictFix(t, true)
		f.publish(records)
		require.NoError(t, apply(t, f.m, QueueCommand{Kind: DeleteQueue, Queue: queueName, Incarnation: f.inc}).Err())
		require.Empty(t, journalHolds(f.m))
		require.Zero(t, f.j.live())
	})
	t.Run("dead-letter ref move", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{})
		f.declare(spliceDLQ, false)
		wire, err := EncodePublishBatchRecords(queueName, f.inc[queueName], dictRecords(dictHeader("", 120), 4, 120, 5))
		require.NoError(t, err)
		f.publishWire(wire, nil)
		ids := f.reject(queueName, 4)
		for _, id := range ids {
			f.plan(id, spliceDLQ)
		}
		require.Len(t, journalHolds(f.m), 1)
		head := f.m.state.DeadLetters[ids[0]].Message.cold.head
		span := [2]int64{head.start, head.end()}
		require.Equal(t, 4+1, journalHolds(f.m)[span], "four bodies and one live head")
		require.EqualValues(t, 4, head.refs)
		prefix := refPrefix(clusterpayload.RawEnvelope, 40, 120, 3)
		for _, id := range ids[:3] {
			require.NoError(t, f.moveRefs(spliceDLQ, DeadLetterRefRecord{Move: id, Skip: 21, Prefix: prefix}).Err())
		}
		require.Equal(t, 3+2, journalHolds(f.m)[span], "three moved bodies hold their span only; the pending source keeps its body and head")
		require.EqualValues(t, 1, head.refs)
		f.purge(spliceDLQ)
		require.Equal(t, 2, journalHolds(f.m)[span])
		f.m.ReleaseJournalSources()
		require.Zero(t, f.j.live(), "the journal gets every hold back")
		require.Zero(t, f.j.live())
	})
	t.Run("restored repeat run", func(t *testing.T) {
		f := newDictFix(t, true)
		f.publish(records)
		state, refs := capture(t, f.m)
		split, refs := resplit(f.j, refs)
		restored := &Machine{}
		require.NoError(t, restored.RestoreRefs(state, refs, split.spanHolds()))
		head := restored.state.Queues[queueName].Ready[0].cold.head
		require.EqualValues(t, 3, head.refs, "the repeat path takes a ref for each of the 3 messages")
		span := [2]int64{head.start, head.end()}
		require.Equal(t, 1, journalHolds(restored)[span], "the live head holds its own span once")
		deliveries := f.claimResponse(restored, 3).Deliveries
		f.settle(restored, AckMessage, deliveries[0].Attempt)
		f.settle(restored, AckMessage, deliveries[1].Attempt)
		require.EqualValues(t, 1, head.refs)
		require.Equal(t, 1, journalHolds(restored)[span])
		third := restored.state.Queues[queueName].Sessions[1].Flights[deliveries[2].Attempt]
		got, err := deliveredBytes(third)
		require.NoError(t, err, "the span is still retained for the third message")
		require.Equal(t, concat(header, records[2].Body), got)
		f.settle(restored, AckMessage, deliveries[2].Attempt)
		require.Empty(t, journalHolds(restored))
		require.Zero(t, split.live())
	})
}

// nullSource is a journal span that reads zeros. The heap test never reads a body.
type nullSource struct{ start, end int64 }

func (s nullSource) ReadAt(p []byte, _ int64) (int, error) { return len(p), nil }
func (s nullSource) JournalSpan() (int64, int64, int64)    { return s.start, s.end, s.start }
func (s nullSource) SpanHolds() clusterproposal.SpanHolds  { return nopSpanHolds{} }
func (s nullSource) ColdJournalSource() io.ReaderAt        { return s }

func heapInUse() uint64 {
	var stats runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

// fillWithBatches publishes count messages as 2-message batches of 4 KiB headers. dict chooses
// whether the headers repeat inside a batch or travel inside each record.
func fillWithBatches(t *testing.T, count int, dict bool) *Machine {
	t.Helper()
	m := &Machine{}
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	var start int64
	for i := 0; i < count; i += 2 {
		header := bigPrefixVaried(4096, uint64(i))
		var wire []byte
		var err error
		if dict {
			wire, err = EncodePublishBatchRecords(queueName, declared.Queue.Incarnation, []PublishRecord{{Prefix: header, Body: []byte{1}}, {Prefix: header, Body: []byte{2}}})
		} else {
			wire, err = EncodePublishBatch(queueName, declared.Queue.Incarnation, [][]byte{concat(header, []byte{1}), concat(header, []byte{2})})
		}
		require.NoError(t, err)
		_, err = m.ApplyJournaled(wire, false, nullSource{start: start, end: start + int64(len(wire))})
		require.NoError(t, err)
		start += int64(len(wire))
	}
	return m
}

func TestIO8DictWorstCaseHeapIsBounded(t *testing.T) {
	const messages = 200_000
	var perMessage [2]float64
	for i, dict := range []bool{false, true} {
		before := heapInUse()
		m := fillWithBatches(t, messages, dict)
		after := heapInUse()
		perMessage[i] = float64(after-before) / messages
		require.EqualValues(t, messages, m.state.messages)
		runtime.KeepAlive(m)
		t.Logf("dict=%v: %.1f heap bytes per message", dict, perMessage[i])
	}
	require.LessOrEqual(t, perMessage[1], perMessage[0]+32, "the head is a journal ref, not bytes in RAM")
}

func TestIO8DictStructSizes(t *testing.T) {
	require.EqualValues(t, 64, unsafe.Sizeof(messageState{}))
	require.LessOrEqual(t, unsafe.Sizeof(journalHead{}), uintptr(48))
	require.LessOrEqual(t, unsafe.Sizeof(journalBody{}), uintptr(144))
	require.LessOrEqual(t, unsafe.Sizeof(QueueCommand{}), uintptr(256))
}

// TestIO8DictHeadCountersAreBounded pins the bounds that keep journalHead at 48 bytes: a span longer
// than a uint32 never becomes a head, and a restored head never shares more records than a batch has.
func TestIO8DictHeadCountersAreBounded(t *testing.T) {
	ref := clusterproposal.BodyRef{SpanStart: 1 << 40, SpanEnd: 1<<40 + math.MaxUint32, Offset: 7, Size: 9, CRC: 3}
	head, err := newJournalHead(nil, 5, ref, 9, true)
	require.NoError(t, err)
	require.Equal(t, ref, clusterproposal.BodyRef{SpanStart: head.start, SpanEnd: head.end(), Offset: head.rel, Size: uint32(head.size), CRC: head.crc})
	ref.SpanEnd++
	_, err = newJournalHead(nil, 5, ref, 9, true)
	require.Error(t, err, "a span past a uint32 is refused, not truncated")

	var d refDecoder
	prev := &journalHead{size: 9, refs: MaxPublishBatchMessages - 1}
	_, err = d.head(true, prev, 1)
	require.NoError(t, err)
	require.EqualValues(t, MaxPublishBatchMessages, prev.refs)
	_, err = d.head(true, prev, 1)
	require.ErrorIs(t, err, errInvalidRefSnapshot, "no batch has more records to share one head")
	require.EqualValues(t, MaxPublishBatchMessages, prev.refs)
}

// coldBenchUnranged is a coldBenchSource with no node-wide range reader, so every range is its own pread.
type coldBenchUnranged struct{ s *coldBenchSource }

func (u coldBenchUnranged) ReadAt(p []byte, x int64) (int, error) { return u.s.ReadAt(p, x) }
func (u coldBenchUnranged) JournalSpan() (int64, int64, int64)    { return u.s.JournalSpan() }
func (u coldBenchUnranged) SpanHolds() clusterproposal.SpanHolds  { return u.s.SpanHolds() }

// BenchmarkIO8DictColdClaim32 is the cost of a headed cold claim against the same envelopes stored
// whole: one batch of 32 envelopes of 1 KiB body and a 21 byte header, published, claimed with every
// body cold, and acked. reads/op is the preads one claim issues: 1 when ranged, 32 plain or 33 headed when not.
func BenchmarkIO8DictColdClaim32(b *testing.B) {
	const count = 32
	header := dictHeader("bench", 1<<10)
	records := dictRecords(header, count, 1<<10, 1)
	for _, headed := range []bool{false, true} {
		for _, ranged := range []bool{true, false} {
			name := map[bool]string{false: "plain", true: "headed"}[headed] + "/" + map[bool]string{true: "ranged", false: "unranged"}[ranged]
			b.Run(name, func(b *testing.B) {
				m := &Machine{}
				send := func(c QueueCommand) QueueResponse {
					data, err := EncodeCommand(c)
					require.NoError(b, err)
					response, err := DecodeResponse(m.Apply(data))
					require.NoError(b, err)
					require.NoError(b, response.Err())
					return response
				}
				inc := send(QueueCommand{Kind: DeclareQueue, Queue: "/dict-bench"}).Queue.Incarnation
				send(QueueCommand{Kind: OpenQueueSession, Queue: "/dict-bench", Incarnation: inc, Session: 1,
					Owner: "bench", Prefetch: 100, Consumer: true, Deadline: 10})
				m.state.inlineBytes = maxInlineBodyBytes
				var wire []byte
				var err error
				if headed {
					wire, err = EncodePublishBatchRecords("/dict-bench", inc, records)
				} else {
					wire, err = EncodePublishBatch("/dict-bench", inc, envelopes(records))
				}
				require.NoError(b, err)
				image := append(bytes.Repeat([]byte{0xee}, 777), wire...)
				file, err := os.Create(filepath.Join(b.TempDir(), "journal"))
				require.NoError(b, err)
				defer file.Close()
				_, err = file.Write(image)
				require.NoError(b, err)
				journal := &coldBenchJournal{file: file}
				var source io.ReaderAt = &coldBenchSource{journal: journal, start: 777, end: int64(len(image))}
				if !ranged {
					source = coldBenchUnranged{source.(*coldBenchSource)}
				}
				sequence, attempt := uint64(0), AttemptID(0)
				command := func(c QueueCommand) []byte {
					sequence++
					c.Queue, c.Incarnation, c.Session, c.Owner, c.Sequence = "/dict-bench", inc, 1, "bench", sequence
					data, err := EncodeCommand(c)
					require.NoError(b, err)
					return data
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					_, err := m.ApplyJournaled(wire, false, source)
					require.NoError(b, err)
					inline, encode, err := m.ApplyJournaledReply(command(QueueCommand{Kind: ClaimBatch, ClaimLimit: count, ClaimBytes: MaxClaimBatchBytes}), true, nil)
					require.NoError(b, err)
					if encode != nil {
						inline, err = encode()
						require.NoError(b, err)
					}
					if len(inline) < count*len(records[0].Body) {
						b.Fatalf("reply carries %d bytes", len(inline))
					}
					attempts := make([]AttemptID, count)
					for j := range attempts {
						attempt++
						attempts[j] = attempt
					}
					_, err = m.ApplyCommitted(command(QueueCommand{Kind: SettleBatch, Settlement: AckMessage, Attempts: attempts}), false)
					require.NoError(b, err)
				}
				b.StopTimer()
				b.ReportMetric(float64(journal.reads.Load())/float64(b.N), "reads/op")
			})
		}
	}
}

func TestIO8DictCRCRangesSkipTheDictionary(t *testing.T) {
	header := dictHeader("crc-ranges", 100)
	big := pattern(40<<10, 77)
	records := append(dictRecords(header, 3, 100, 1), PublishRecord{Body: big})
	records = append(records, dictRecords(header, 2, 100, 9)...)
	frame, err := EncodePublishBatchRecords(queueName, 1, records)
	require.NoError(t, err)
	require.NotZero(t, frame[2]&flagHeaderDict)
	ranges := (&Machine{}).JournalBodyCRCRanges(frame)
	require.Len(t, ranges, 1, "only the whole 40 KiB record is long enough for a range")
	require.Equal(t, big, frame[ranges[0].Offset:ranges[0].Offset+ranges[0].Length])
	plain, err := EncodePublishBatch(queueName, 1, [][]byte{{1}, big})
	require.NoError(t, err)
	require.Len(t, (&Machine{}).JournalBodyCRCRanges(plain), 1)
}

// spanOnly is a source with a span but no Retain, and failSecondRetain one whose second Retain fails.
type spanOnly struct{ io.ReaderAt }

func (s spanOnly) JournalSpan() (int64, int64, int64) { return 0, 1 << 20, 0 }

type failSecondRetain struct {
	spanOnly
	calls *int
}

func (s failSecondRetain) SpanHolds() clusterproposal.SpanHolds {
	return failHolds(func() error {
		*s.calls++
		if *s.calls == 2 {
			return fmt.Errorf("injected retain failure")
		}
		return nil
	})
}

func TestIO8DictHeadLeaseSources(t *testing.T) {
	header := dictHeader("sources", 20)
	records := dictRecords(header, 3, 20, 1)
	wire, err := EncodePublishBatchRecords(queueName, 1, records)
	require.NoError(t, err)
	command, err := DecodeCommand(wire)
	require.NoError(t, err)
	build := func(source io.ReaderAt, state *machineState) (messageState, error) {
		dict, rest, ok := parseBatchDict(command.Body)
		require.True(t, ok)
		dict.at = int64(len(wire) - len(command.Body))
		size := binary.BigEndian.Uint32(rest) & dictSizeMask
		origin := journalBodyOrigin{source: source, offset: dict.at + int64(len(command.Body)-len(rest)) + publishBatchLengthBytes, state: state}
		return origin.build(1, rest[publishBatchLengthBytes:publishBatchLengthBytes+size], &dict, 0)
	}
	reader := bytes.NewReader(wire)
	t.Run("span holds: the head holds the command span apart from its body", func(t *testing.T) {
		m, err := build(&hotPayloadSource{Reader: reader}, &machineState{})
		require.NoError(t, err)
		require.True(t, m.cold.head.held)
		require.True(t, m.cold.held)
		require.Equal(t, [2]int64{0, int64(len(wire))}, [2]int64{m.cold.head.start, m.cold.head.end()})
	})
	t.Run("no span holds: the head is still released", func(t *testing.T) {
		state := &machineState{}
		m, err := build(spanOnly{reader}, state)
		require.NoError(t, err)
		require.False(t, m.cold.held)
		require.False(t, m.cold.head.held)
		require.NotNil(t, m.cold.head)
		state.releaseJournalSource(m)
		require.Empty(t, state.pending, "an unheld body and head queue no release")
		got, err := deliveredBytes(m)
		require.NoError(t, err)
		require.Equal(t, concat(header, records[0].Body), got)
	})
	t.Run("a failing retain is an error", func(t *testing.T) {
		calls := 0
		_, err := build(failSecondRetain{spanOnly{reader}, &calls}, &machineState{})
		require.ErrorContains(t, err, "injected retain failure")
	})
	t.Run("a span too small for the header is an error", func(t *testing.T) {
		_, err := build(&rangeSpanSource{node: &nodeJournal{data: wire}, start: 0, end: 10}, &machineState{})
		require.Error(t, err)
	})
}

// shortReaderAt reads one byte fewer than asked and reports no error.
type shortReaderAt struct{}

func (shortReaderAt) ReadAt(p []byte, _ int64) (int, error) { return len(p) - 1, nil }

func TestIO8DictHeadReadErrors(t *testing.T) {
	head := &journalHead{reader: shortReaderAt{}, size: 10, crc: 1}
	require.ErrorIs(t, head.read(make([]byte, 10)), io.ErrUnexpectedEOF)
	head.reader = failingReaderAt{}
	require.ErrorContains(t, head.read(make([]byte, 10)), "read journal queue header")
}

func TestIO8DictPublishHonoursCapacity(t *testing.T) {
	f := newDictFix(t, true)
	f.m.state.messages = f.m.state.messageCap()
	wire, err := EncodePublishBatchRecords(queueName, f.inc, dictRecords(dictHeader("full", 5), 3, 5, 1))
	require.NoError(t, err)
	reply, err := f.m.ApplyJournaled(wire, true, f.j.source(wire))
	require.NoError(t, err)
	require.Equal(t, errorsToCode[ErrCapacity], mustDecode(t, reply).Code)
	require.Empty(t, f.m.state.Queues[queueName].Ready)
	require.Empty(t, journalHolds(f.m), "a refused batch holds no lease")
	require.Zero(t, f.m.state.headed)
}

// headRecord is one record page of a ref snapshot that holds a single headed record of the given shape.
func headDecode(t *testing.T, rec []byte, refs []clusterproposal.BodyRef) error {
	t.Helper()
	page := append(binary.AppendVarint(nil, 1), rec...)
	pages := binary.LittleEndian.AppendUint32(nil, uint32(len(page)))
	pages = binary.LittleEndian.AppendUint32(pages, crc32.Checksum(page, journalBodyChecksum))
	pages = append(pages, page...)
	j := &fakeJournal{data: make([]byte, 1000)}
	d := &refDecoder{pages: pages, state: &machineState{holds: j.spanHolds()}, refs: refs}
	_, _, err := d.message(0, false, 0)
	return err
}

func TestIO8DictRestoreRefusesBadHeadedRecords(t *testing.T) {
	body := clusterproposal.BodyRef{SpanStart: 0, SpanEnd: 500, Offset: 100, Size: 40, CRC: 1}
	head := clusterproposal.BodyRef{SpanStart: 0, SpanEnd: 500, Offset: 10, Size: 21, CRC: 2}
	ref := byte(recHeaded)
	for name, tc := range map[string]struct {
		rec  []byte
		refs []clusterproposal.BodyRef
		ok   bool
	}{
		"good":                        {[]byte{ref, 21}, []clusterproposal.BodyRef{body, head}, true},
		"head ref missing":            {[]byte{ref, 21}, []clusterproposal.BodyRef{body}, false},
		"head length truncated":       {[]byte{ref}, []clusterproposal.BodyRef{body, head}, false},
		"head shorter than 7":         {[]byte{ref, 6}, []clusterproposal.BodyRef{body, head}, false},
		"head longer than 4096":       {[]byte{ref, 0x81, 0x20}, []clusterproposal.BodyRef{body, head}, false},
		"head ref size differs":       {[]byte{ref, 22}, []clusterproposal.BodyRef{body, head}, false},
		"head ref outside its span":   {[]byte{ref, 21}, []clusterproposal.BodyRef{body, {SpanStart: 0, SpanEnd: 20, Offset: 10, Size: 21}}, false},
		"head makes the body 32 KiB":  {[]byte{ref, 21}, []clusterproposal.BodyRef{{SpanStart: 0, SpanEnd: 500, Size: minJournalBodyBytes - 10}, head}, false},
		"repeat and inline":           {[]byte{ref | recHeadRepeat | recInline, 21, 40}, nil, false},
		"repeat without head":         {[]byte{recHeadRepeat}, []clusterproposal.BodyRef{body}, false},
		"headed and spliced":          {[]byte{ref | recSpliced, 1}, []clusterproposal.BodyRef{body, head}, false},
		"headed and logical":          {[]byte{ref | recLogical, 99}, []clusterproposal.BodyRef{body, head}, false},
		"inline head not below body":  {append([]byte{ref | recInline, 21, 21}, make([]byte, 21)...), nil, false},
		"inline head below body":      {append([]byte{ref | recInline, 21, 22}, make([]byte, 22)...), nil, true},
		"inline head length too long": {append([]byte{ref | recInline, 0x81, 0x20, 0x90, 0x20}, make([]byte, 100)...), nil, false},
	} {
		err := headDecode(t, tc.rec, tc.refs)
		if tc.ok {
			require.NoError(t, err, name)
		} else {
			require.ErrorIs(t, err, errInvalidRefSnapshot, name)
		}
	}
}
