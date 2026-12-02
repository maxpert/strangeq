package clusterqueue

import (
	"encoding/binary"
	"fmt"
	"reflect"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// dictFuzzProgram turns fuzz bytes into a batch: 2 to 64 records, each either whole or using one of four headers.
// An odd first byte instead fills all 16 dictionary slots with distinct headers of 4094 to 4096 bytes, so
// the section runs past 65,535 bytes.
func dictFuzzProgram(data []byte) []PublishRecord {
	at := 0
	next := func() int {
		if len(data) == 0 {
			return 0
		}
		b := data[at%len(data)]
		at++
		return int(b)
	}
	if next()&1 == 1 {
		return dictFuzzWideProgram(next, maxDictHeader-next()%3)
	}
	headers := make([][]byte, 4)
	for i := range headers {
		headers[i] = dictHeader(fmt.Sprintf("fz%d-%d", i, next()%7), next()*3)
	}
	records := make([]PublishRecord, 2+next()%(MaxPublishBatchMessages-1))
	for i := range records {
		switch choice := next() % 6; {
		case choice < 4:
			records[i].Prefix = headers[choice]
		case choice == 4:
			records[i].Prefix = headers[next()%4][:next()%len(headers[0])]
		}
		records[i].Body = pattern(next()%300, uint64(next()))
	}
	return records
}

func dictFuzzWideProgram(next func() int, headerLen int) []PublishRecord {
	records := make([]PublishRecord, 2*maxDictEntries+next()%(MaxPublishBatchMessages-2*maxDictEntries+1))
	for i := range records {
		records[i].Prefix = bigPrefixVaried(headerLen, uint64(i/2%maxDictEntries))
		if i >= 2*maxDictEntries {
			records[i].Prefix = bigPrefixVaried(headerLen, uint64(next()%maxDictEntries))
		}
		records[i].Body = pattern(next()%300, uint64(next()))
	}
	return records
}

func FuzzIO8PublishBatchDict(f *testing.F) {
	header := dictHeader("seed", 40)
	for _, records := range [][]PublishRecord{
		dictRecords(header, 2, 40, 1),
		append(dictRecords(header, 5, 10, 2), PublishRecord{Body: []byte("whole")}),
		{{Prefix: header, Body: nil}, {Prefix: header, Body: []byte{1}}, {Prefix: header, Body: []byte{2}}},
	} {
		frame, err := EncodePublishBatchRecords(queueName, 1, records)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(frame[framePrefix+frameMeta(frame):], byte(1))
		f.Add([]byte{3, 1, 4, 1, 5, 9, 2, 6}, byte(0))
	}
	f.Add([]byte{}, byte(1))
	for sel := range byte(3) {
		f.Add([]byte{1, sel}, byte(0))
	}
	f.Fuzz(func(t *testing.T, data []byte, mode byte) {
		if mode&1 == 0 {
			dictFuzzStructured(t, data)
			return
		}
		dictFuzzForged(t, data)
	})
}

// dictFuzzStructured encodes a batch built from data and checks that every path delivers the
// same envelopes, and that the dictionary never makes the frame larger.
func dictFuzzStructured(t *testing.T, data []byte) {
	records := dictFuzzProgram(data)
	cold := newDictFix(t, true)
	frame, err := EncodePublishBatchRecords(queueName, cold.inc, records)
	require.NoError(t, err)
	require.LessOrEqual(t, len(frame), plainBatchBytes(frame, records))
	command, err := DecodeCommand(frame)
	require.NoError(t, err)
	again, err := EncodeCommand(command)
	require.NoError(t, err)
	require.Equal(t, frame, again, "decode then encode gives the frame back")

	cold.publishWire(frame)
	inline := newDictFix(t, false)
	inline.publishWire(frame)
	plain := &Machine{}
	require.NoError(t, apply(t, plain, QueueCommand{Kind: DeclareQueue, Queue: queueName}).Err())
	_, err = plain.ApplyCommitted(frame, false)
	require.NoError(t, err)

	want := envelopes(records)
	for name, f := range map[string]*dictFix{"cold": cold, "inline": inline} {
		for done := 0; done < len(want); {
			got := f.claim(MaxClaimBatchMessages)
			require.NotEmpty(t, got, name)
			for i, body := range got {
				require.Equal(t, bodyOrNil(want[done+i]), bodyOrNil(body), "%s record %d", name, done+i)
			}
			done += len(got)
		}
	}
}

// dictFuzzForged feeds arbitrary bytes as the body of a dictionary batch. A body that decodes must
// apply, deliver exactly what its records say, and decode to the same value after a re-encode.
func dictFuzzForged(t *testing.T, data []byte) {
	if len(data) > MaxPublishBatchBytes {
		return
	}
	command := QueueCommand{Kind: PublishBatch, Queue: queueName}
	frame, err := commandFrame(&command, flagHeaderDict, len(data), nil)
	require.NoError(t, err)
	frame = append(frame, data...)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	decoded, err := DecodeCommand(frame)
	runtime.ReadMemStats(&after)
	require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<10+160*len(data)))
	if err != nil {
		require.ErrorIs(t, err, ErrInvalidCommand)
		return
	}
	require.True(t, decoded.isHeaderDict())
	reencoded, err := EncodeCommand(decoded)
	require.NoError(t, err)
	round, err := DecodeCommand(reencoded)
	require.NoError(t, err)
	require.True(t, reflect.DeepEqual(decoded, round))

	deliverForged(t, decoded)
}

// deliverForged applies a decoded dictionary batch on a cold and an inline machine and requires the
// same delivered envelopes from both.
func deliverForged(t *testing.T, c QueueCommand) {
	var want [][]byte
	dict, rest, _ := parseBatchDict(c.Body)
	for len(rest) > 0 {
		index, size := dict.word(binary.BigEndian.Uint32(rest))
		stored := rest[publishBatchLengthBytes : publishBatchLengthBytes+int(size)]
		if index != 0 {
			stored = concat(dict.header(index-1), stored)
		}
		want = append(want, stored)
		rest = rest[publishBatchLengthBytes+int(size):]
	}
	wire, err := EncodeCommand(c)
	require.NoError(t, err)
	for name, cold := range map[string]bool{"cold": true, "inline": false} {
		f := newDictFix(t, cold)
		f.publishWire(wire)
		var got [][]byte
		for len(got) < len(want) {
			batch := f.claim(MaxClaimBatchMessages)
			require.NotEmpty(t, batch, name)
			for _, body := range batch {
				got = append(got, bodyOrNil(body))
			}
		}
		for i := range want {
			require.Equal(t, bodyOrNil(want[i]), got[i], "%s record %d", name, i)
		}
	}
}

func bodyOrNil(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}
