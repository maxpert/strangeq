package clusterqueue

import (
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

// plainTag is PublishTag without methods: what encoding/json does with the
// same fields and struct tags.
type plainTag struct {
	ID  [2]uint64 `json:"I"`
	Seq uint64    `json:"S"`
	T   int64     `json:"T"`
	P   uint64    `json:"P,omitempty"`
	N   uint8     `json:"N,omitempty"`
}

func (p plainTag) tag() PublishTag { return PublishTag{ID: p.ID, Seq: p.Seq, T: p.T, P: p.P, N: p.N} }

func codecTags() []PublishTag {
	return []PublishTag{
		{ID: EnqueuerID{1, 2}, Seq: 1, T: 0},
		{ID: EnqueuerID{1, 2}, Seq: 5, T: 9},
		{ID: EnqueuerID{0, 1}, Seq: 1, T: 1_700_000_000_000},
		{ID: EnqueuerID{1, 0}, Seq: math.MaxUint64, T: math.MaxInt64},
		{ID: EnqueuerID{math.MaxUint64, math.MaxUint64}, Seq: 10, T: math.MinInt64},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: -6},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: 1},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: 64},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: math.MaxUint8},
		{ID: EnqueuerID{0x1234567890abcdef, 0xfedcba0987654321}, Seq: 123456, T: 1_700_000_000_000},
		{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, P: 4},
		{ID: EnqueuerID{3, 4}, Seq: math.MaxUint64, T: math.MinInt64, P: math.MaxUint64 - 1},
		{ID: EnqueuerID{math.MaxUint64, math.MaxUint64}, Seq: math.MaxUint64, T: math.MinInt64, P: math.MaxUint64, N: math.MaxUint8},
	}
}

func TestPublishTagEncodeMatchesStdlib(t *testing.T) {
	for _, tag := range codecTags() {
		want, err := json.Marshal(plainTag{ID: tag.ID, Seq: tag.Seq, T: tag.T, P: tag.P, N: tag.N})
		require.NoError(t, err)
		require.Equal(t, string(want), string(tag.appendJSON(nil)), "%+v", tag)
		got, err := json.Marshal(tag)
		require.NoError(t, err)
		require.Equal(t, string(want), string(got), "the struct tags and the appender agree")
		var back PublishTag
		require.NoError(t, json.Unmarshal(want, &back))
		require.Equal(t, tag, back)
	}
}

// TestPublishTagTailMatchesStdlib checks the spliced tail against what
// encoding/json writes for the same members after the untagged header.
func TestPublishTagTailMatchesStdlib(t *testing.T) {
	for _, tag := range codecTags() {
		for _, copySource := range []uint64{0, 1, 4, math.MaxUint64} {
			c := QueueCommand{Kind: PublishDeadLetter, Queue: queueName, Incarnation: 7, MachineVersion: 4,
				CommandDedup: &CommandDedup{Publisher: tag, CopySource: copySource}}
			untagged := c
			untagged.CommandDedup = nil
			head, err := json.Marshal(&untagged)
			require.NoError(t, err)
			want := string(head[:len(head)-1]) + `,"PT":`
			plain, err := json.Marshal(plainTag{ID: tag.ID, Seq: tag.Seq, T: tag.T, P: tag.P, N: tag.N})
			require.NoError(t, err)
			want += string(plain)
			if copySource != 0 {
				want += `,"CopyOf":` + strconv.FormatUint(copySource, 10)
			}
			want += "}"

			var members [publisherTailBytes]byte
			tail := takePublisherTail(&c, members[:0])
			require.Equal(t, want, string(head[:len(head)-1])+string(tail), "%+v copy %d", tag, copySource)
			require.Nil(t, c.CommandDedup)
			require.LessOrEqual(t, len(tail), publisherTailBytes)
		}
	}
	var members [publisherTailBytes]byte
	require.Nil(t, takePublisherTail(&QueueCommand{Kind: PublishMessage}, members[:0]))
}

func TestPublishTagTailIsTheWholeEncoderOutput(t *testing.T) {
	record := PublishRecord{Prefix: []byte("pre"), Body: []byte("hello")}
	for _, tag := range codecTags() {
		if tag.N != 0 {
			continue
		}
		got, err := EncodeTaggedPublishCommand(queueName, 7, record, tag)
		require.NoError(t, err)
		plain, err := json.Marshal(plainTag{ID: tag.ID, Seq: tag.Seq, T: tag.T, P: tag.P})
		require.NoError(t, err)
		want := `{"Kind":9,"Queue":"/integration","Incarnation":7,"PT":` + string(plain) + `}`
		require.Equal(t, want, string(got[framePrefix:framePrefix+len(want)]))
		decoded, err := DecodeCommand(got)
		require.NoError(t, err)
		require.Equal(t, tag, decoded.PublisherTag())
		require.Equal(t, []byte("prehello"), decoded.Body)
	}
	copyOf := QueueCommand{Kind: PublishDeadLetter, Queue: queueName, Incarnation: 7, Body: []byte("x"), CommandDedup: &CommandDedup{CopySource: 9}, DeadLetterMove: 9}
	got, err := EncodeCommand(copyOf)
	require.NoError(t, err)
	require.Contains(t, string(got), `,"CopyOf":9}`)
	decoded, err := DecodeCommand(got)
	require.NoError(t, err)
	require.EqualValues(t, 9, decoded.copySource())
}

type tagCase struct {
	name, input string
	accepted    bool
}

func tagCases() []tagCase {
	return []tagCase{
		{"plain", `{"I":[1,2],"S":5,"T":9}`, true},
		{"negative T", `{"I":[1,2],"S":5,"T":-9}`, true},
		{"zero T", `{"I":[1,2],"S":5,"T":0}`, true},
		{"zero ID words", `{"I":[0,0],"S":5,"T":9}`, true},
		{"fence", `{"I":[1,2],"S":5,"T":9,"N":2}`, true},
		{"predecessor", `{"I":[1,2],"S":5,"T":9,"P":4}`, true},
		{"predecessor max", `{"I":[1,2],"S":5,"T":9,"P":18446744073709551615}`, true},
		{"predecessor and N", `{"I":[1,2],"S":5,"T":9,"P":4,"N":2}`, true},
		{"N max", `{"I":[1,2],"S":5,"T":9,"N":255}`, true},
		{"max uint64", `{"I":[18446744073709551615,18446744073709551615],"S":18446744073709551615,"T":9}`, true},
		{"T extremes", `{"I":[1,2],"S":5,"T":9223372036854775807}`, true},
		{"T min", `{"I":[1,2],"S":5,"T":-9223372036854775808}`, true},

		{"empty", ``, false},
		{"null", `null`, false},
		{"true", `true`, false},
		{"string", `"x"`, false},
		{"array", `[1,2,3]`, false},
		{"empty object", `{}`, false},
		{"zero tag", `{"I":[0,0],"S":0,"T":0}`, false},
		{"wrong field", `{"I":[1,2],"X":5,"T":9}`, false},
		{"wrong first field", `{"J":[1,2],"S":5,"T":9}`, false},
		{"wrong S name", `{"I":[1,2],"X":5,"T":9}`, false},
		{"wrong T name", `{"I":[1,2],"S":5,"X":9}`, false},
		{"wrong N name", `{"I":[1,2],"S":5,"T":9,"M":2}`, false},
		{"wrong closing of ID", `{"I":[1,2}],"S":5,"T":9}`, false},
		{"missing T", `{"I":[1,2],"S":5}`, false},
		{"missing S", `{"I":[1,2],"T":9}`, false},
		{"missing I", `{"S":5,"T":9}`, false},
		{"missing ID word", `{"I":[1],"S":5,"T":9}`, false},
		{"extra ID word", `{"I":[1,2,3],"S":5,"T":9}`, false},
		{"empty ID", `{"I":[],"S":5,"T":9}`, false},
		{"ID not an array", `{"I":1,"S":5,"T":9}`, false},
		{"truncated", `{"I":[1,2],"S":5,"T":9`, false},
		{"truncated number", `{"I":[1,2],"S":5,"T":`, false},
		{"trailing garbage", `{"I":[1,2],"S":5,"T":9}x`, false},
		{"trailing brace", `{"I":[1,2],"S":5,"T":9}}`, false},
		{"trailing comma", `{"I":[1,2],"S":5,"T":9,}`, false},
		{"trailing comma after N", `{"I":[1,2],"S":5,"T":9,"N":2,}`, false},
		{"trailing space", `{"I":[1,2],"S":5,"T":9} `, false},
		{"leading space", ` {"I":[1,2],"S":5,"T":9}`, false},
		{"inner space", `{"I":[1, 2],"S":5,"T":9}`, false},
		{"space after colon", `{"I": [1,2],"S":5,"T":9}`, false},
		{"newline", "{\"I\":[1,2],\"S\":5,\n\"T\":9}", false},
		{"reordered", `{"S":5,"I":[1,2],"T":9}`, false},
		{"T before S", `{"I":[1,2],"T":9,"S":5}`, false},
		{"N first", `{"N":2,"I":[1,2],"S":5,"T":9}`, false},
		{"unknown field", `{"I":[1,2],"S":5,"T":9,"Z":1}`, false},
		{"duplicate field", `{"I":[1,2],"S":5,"S":6,"T":9}`, false},
		{"lower case", `{"i":[1,2],"s":5,"t":9}`, false},
		{"N zero", `{"I":[1,2],"S":5,"T":9,"N":0}`, false},
		{"P zero", `{"I":[1,2],"S":5,"T":9,"P":0}`, false},
		{"P after N", `{"I":[1,2],"S":5,"T":9,"N":2,"P":4}`, false},
		{"P before T", `{"I":[1,2],"S":5,"P":4,"T":9}`, false},
		{"P twice", `{"I":[1,2],"S":5,"T":9,"P":4,"P":4}`, false},
		{"P negative", `{"I":[1,2],"S":5,"T":9,"P":-1}`, false},
		{"P leading zero", `{"I":[1,2],"S":5,"T":9,"P":04}`, false},
		{"P overflow", `{"I":[1,2],"S":5,"T":9,"P":18446744073709551616}`, false},
		{"P empty", `{"I":[1,2],"S":5,"T":9,"P":}`, false},
		{"N 256", `{"I":[1,2],"S":5,"T":9,"N":256}`, false},
		{"N 300", `{"I":[1,2],"S":5,"T":9,"N":300}`, false},
		{"N negative", `{"I":[1,2],"S":5,"T":9,"N":-1}`, false},
		{"N leading zero", `{"I":[1,2],"S":5,"T":9,"N":02}`, false},
		{"N empty", `{"I":[1,2],"S":5,"T":9,"N":}`, false},
		{"N string", `{"I":[1,2],"S":5,"T":9,"N":"2"}`, false},
		{"N then another", `{"I":[1,2],"S":5,"T":9,"N":2,"N":3}`, false},
		{"leading zero ID", `{"I":[01,2],"S":5,"T":9}`, false},
		{"leading zero S", `{"I":[1,2],"S":05,"T":9}`, false},
		{"leading zero T", `{"I":[1,2],"S":5,"T":09}`, false},
		{"double zero", `{"I":[1,2],"S":00,"T":9}`, false},
		{"plus sign", `{"I":[1,2],"S":+5,"T":9}`, false},
		{"plus sign T", `{"I":[1,2],"S":5,"T":+9}`, false},
		{"negative S", `{"I":[1,2],"S":-5,"T":9}`, false},
		{"negative ID", `{"I":[-1,2],"S":5,"T":9}`, false},
		{"negative zero T", `{"I":[1,2],"S":5,"T":-0}`, false},
		{"lone minus T", `{"I":[1,2],"S":5,"T":-}`, false},
		{"fraction S", `{"I":[1,2],"S":5.0,"T":9}`, false},
		{"fraction T", `{"I":[1,2],"S":5,"T":9.5}`, false},
		{"exponent S", `{"I":[1,2],"S":5e0,"T":9}`, false},
		{"exponent T", `{"I":[1,2],"S":5,"T":1e3}`, false},
		{"hex", `{"I":[1,2],"S":0x5,"T":9}`, false},
		{"string number", `{"I":[1,2],"S":"5","T":9}`, false},
		{"empty number", `{"I":[1,2],"S":,"T":9}`, false},
		{"uint64 overflow S", `{"I":[1,2],"S":18446744073709551616,"T":9}`, false},
		{"uint64 overflow ID", `{"I":[18446744073709551616,2],"S":5,"T":9}`, false},
		{"huge S", `{"I":[1,2],"S":99999999999999999999999,"T":9}`, false},
		{"T overflow", `{"I":[1,2],"S":5,"T":9223372036854775808}`, false},
		{"T underflow", `{"I":[1,2],"S":5,"T":-9223372036854775809}`, false},
		{"bool", `{"I":[true,2],"S":5,"T":9}`, false},
		{"null number", `{"I":[1,2],"S":null,"T":9}`, false},
		{"NUL", "{\"I\":[1,2],\"S\":5,\"T\":9}\x00", false},
	}
}

// TestPublishTagCodecAgainstStdlib runs each input through the codec and the
// standard decoder. The codec takes only the canonical form, so it may reject
// what encoding/json accepts (spacing, order, extra or repeated fields), but it
// must never accept what encoding/json rejects or read a different value.
func TestPublishTagCodecAgainstStdlib(t *testing.T) {
	for _, c := range tagCases() {
		var got PublishTag
		err := got.UnmarshalJSON([]byte(c.input))
		if !c.accepted {
			require.ErrorIs(t, err, errInvalidPublishTag, c.name)
			require.Zero(t, got, "%s: a rejected input leaves the tag untouched", c.name)
		} else {
			require.NoError(t, err, c.name)
			require.Equal(t, c.input, string(got.appendJSON(nil)), c.name)
		}

		var std plainTag
		stdErr := json.Unmarshal([]byte(c.input), &std)
		if stdErr != nil {
			require.Error(t, err, "%s: encoding/json rejects, so must the codec", c.name)
		}
		if err == nil {
			require.NoError(t, stdErr, c.name)
			require.Equal(t, std.tag(), got, c.name)
		}

		// Inside a command header both decoders see the same value. Whitespace
		// around the member is the header's, not the tag's.
		if strings.TrimSpace(c.input) != c.input {
			continue
		}
		header := `{"Kind":9,"Queue":"/integration","PT":` + c.input + `}`
		var viaCommand QueueCommand
		cmdErr := json.Unmarshal([]byte(header), &viaCommand)
		if err != nil {
			require.Error(t, cmdErr, "%s: the member is rejected in context", c.name)
			_, decodeErr := DecodeCommand(rawFrame(header, []byte("x")))
			require.ErrorIs(t, decodeErr, ErrInvalidCommand, c.name)
		} else {
			require.NoError(t, cmdErr, c.name)
			require.Equal(t, got, viaCommand.PublisherTag(), c.name)
		}
	}
}

func TestPublishTagUnmarshalKeepsValueOnError(t *testing.T) {
	keep := PublishTag{ID: EnqueuerID{1, 2}, Seq: 3, T: 4}
	got := keep
	require.Error(t, got.UnmarshalJSON([]byte(`{"I":[9,9],"S":9,"T":9,"N":0}`)))
	require.Equal(t, keep, got)
	require.NoError(t, got.UnmarshalJSON([]byte(`{"I":[9,9],"S":9,"T":9}`)))
	require.Equal(t, PublishTag{ID: EnqueuerID{9, 9}, Seq: 9, T: 9}, got)
}

func canonicalCheck(t *testing.T, data []byte) {
	var tag PublishTag
	if tag.UnmarshalJSON(data) != nil {
		return
	}
	if string(tag.appendJSON(nil)) != string(data) {
		t.Fatalf("accepted %q but the canonical form is %q", data, tag.appendJSON(nil))
	}
	var std plainTag
	if err := json.Unmarshal(data, &std); err != nil || std.tag() != tag {
		t.Fatalf("accepted %q: encoding/json says %+v, %v; codec says %+v", data, std, err, tag)
	}
	if tag.isZero() {
		t.Fatalf("accepted a zero tag %q", data)
	}
}

func FuzzPublishTagUnmarshal(f *testing.F) {
	for _, c := range tagCases() {
		f.Add([]byte(c.input))
	}
	f.Fuzz(func(t *testing.T, data []byte) { canonicalCheck(t, data) })
}

func FuzzPublishTagRoundTrip(f *testing.F) {
	f.Add(uint64(1), uint64(2), uint64(3), int64(4), uint8(0))
	f.Add(uint64(math.MaxUint64), uint64(0), uint64(math.MaxUint64), int64(math.MinInt64), uint8(255))
	f.Fuzz(func(t *testing.T, hi, lo, seq uint64, ms int64, n uint8) {
		tag := PublishTag{ID: EnqueuerID{hi, lo}, Seq: seq, T: ms, N: n}
		data := tag.appendJSON(nil)
		want, err := json.Marshal(plainTag{ID: tag.ID, Seq: seq, T: ms, N: n})
		require.NoError(t, err)
		require.Equal(t, string(want), string(data))
		var back PublishTag
		err = back.UnmarshalJSON(data)
		if tag.isZero() {
			require.Error(t, err)
			return
		}
		require.NoError(t, err)
		require.Equal(t, tag, back)
		canonicalCheck(t, data)
	})
}

// TestCommandPoolDoesNotLeakBetweenCommands decodes and encodes unlike
// commands from several goroutines. Any field that survived in a pooled
// QueueCommand would show up in a neighbor's result.
func TestCommandPoolDoesNotLeakBetweenCommands(t *testing.T) {
	tag := PublishTag{ID: EnqueuerID{3, 4}, Seq: 5, T: 6}
	record := PublishRecord{Body: []byte("hello")}
	tagged, err := EncodeTaggedPublishCommand(queueName, 7, record, tag)
	require.NoError(t, err)
	untagged, err := EncodePublishCommand(queueName, 7, record)
	require.NoError(t, err)
	fence, err := EncodeFencePublishes(queueName, PublishTag{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: 2})
	require.NoError(t, err)
	assign, err := EncodeCommand(QueueCommand{Kind: SetAssignmentCredit, Queue: queueName, Incarnation: 1, Session: 1,
		Sequence: 1, Owner: "o", Prefetch: 5})
	require.NoError(t, err)
	invalid := rawFrame(`{"Kind":9,"Queue":"/integration","PT":{"I":[1,2],"S":0,"T":1}}`, []byte("x"))

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 300 {
				c, err := DecodeCommand(tagged)
				require.NoError(t, err)
				require.Equal(t, tag, c.PublisherTag())
				_, err = DecodeCommand(invalid)
				require.ErrorIs(t, err, ErrInvalidCommand)
				c, err = DecodeCommand(untagged)
				require.NoError(t, err)
				require.True(t, c.PublisherTag().isZero())
				require.Zero(t, c.copySource())
				c, err = DecodeCommand(assign)
				require.NoError(t, err)
				require.True(t, c.PublisherTag().isZero())
				require.True(t, c.AutoAssign || c.Kind == SetAssignmentCredit)
				c, err = DecodeCommand(fence)
				require.NoError(t, err)
				require.EqualValues(t, 2, c.PublisherTag().N)
				require.Empty(t, c.Body)

				again, err := EncodeTaggedPublishCommand(queueName, 7, record, tag)
				require.NoError(t, err)
				require.Equal(t, tagged, again)
				again, err = EncodePublishCommand(queueName, 7, record)
				require.NoError(t, err)
				require.Equal(t, untagged, again)
				again, err = EncodeCommand(QueueCommand{Kind: SetAssignmentCredit, Queue: queueName, Incarnation: 1,
					Session: 1, Sequence: 1, Owner: "o", Prefetch: 5})
				require.NoError(t, err)
				require.Equal(t, assign, again)
			}
		}()
	}
	wg.Wait()
}

// The tag and copy source sit behind one pointer so an untagged command stays
// in the 256-byte malloc class it had before they existed.
func TestQueueCommandStaysInItsSizeClass(t *testing.T) {
	require.LessOrEqual(t, unsafe.Sizeof(QueueCommand{}), uintptr(256))
	require.EqualValues(t, 64, unsafe.Sizeof(messageState{}))
}

func TestCommandDedupStdMarshalMatchesSplice(t *testing.T) {
	cases := []QueueCommand{
		{Kind: PublishDeadLetter, Queue: queueName, Incarnation: 7, MachineVersion: 4, DeadLetterMove: 9,
			CommandDedup: &CommandDedup{CopySource: 9}},
		{Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{Publisher: PublishTag{ID: EnqueuerID{1, 2}, Seq: 3, T: 4, N: 2}}},
	}
	for _, tag := range codecTags() {
		if tag.N == 0 {
			cases = append(cases, QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: 7, Body: []byte("x"),
				CommandDedup: &CommandDedup{Publisher: tag}})
		}
	}
	for _, c := range cases {
		std, err := json.Marshal(&c)
		require.NoError(t, err)
		frame, err := EncodeCommand(c)
		require.NoError(t, err)
		require.Equal(t, string(std), string(frame[framePrefix:framePrefix+len(std)]))
		var back QueueCommand
		require.NoError(t, json.Unmarshal(std, &back))
		require.Equal(t, c.PublisherTag(), back.PublisherTag())
		require.Equal(t, c.copySource(), back.copySource())
	}
}

func TestUntaggedDecodeAllocatesNoCommandDedup(t *testing.T) {
	record := PublishRecord{Body: []byte("hello")}
	untagged, err := EncodePublishCommand(queueName, 7, record)
	require.NoError(t, err)
	tagged, err := EncodeTaggedPublishCommand(queueName, 7, record, PublishTag{ID: EnqueuerID{1, 2}, Seq: 5, T: 9})
	require.NoError(t, err)

	c, err := DecodeCommand(untagged)
	require.NoError(t, err)
	require.Nil(t, c.CommandDedup)
	c, err = DecodeCommand(tagged)
	require.NoError(t, err)
	require.NotNil(t, c.CommandDedup)
	c, err = DecodeCommand(rawFrame(`{"Kind":9,"Queue":"/integration","CopyOf":0}`, []byte("x")))
	require.NoError(t, err)
	require.Nil(t, c.CommandDedup, "a zero member decodes as no member")

	// The machine's own target has no pool, whose drops under -race add allocations.
	var m Machine
	decode := func(data []byte) float64 {
		return testing.AllocsPerRun(200, func() {
			if _, err := m.decodeCommand(data); err != nil {
				t.Fatal(err)
			}
		})
	}
	require.Equal(t, decode(untagged)+1, decode(tagged), "only a tagged decode allocates the CommandDedup")
}

// The machine decodes into one inline command. It must not keep a command's
// body or tag alive past its apply, or a later command could inherit them.
func TestMachineDecodeTargetIsClearedAfterApply(t *testing.T) {
	var m Machine
	tag := PublishTag{ID: EnqueuerID{1, 2}, Seq: 5, T: 9}
	for _, data := range [][]byte{
		mustEncode(t, QueueCommand{Kind: DeclareQueue, Queue: queueName}),
		mustEncode(t, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("x"), CommandDedup: &CommandDedup{Publisher: tag}}),
		[]byte("not a command"),
	} {
		m.Apply(data)
		require.True(t, reflect.ValueOf(m.decoded).IsZero())
	}
}
