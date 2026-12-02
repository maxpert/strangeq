package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// requireMsgpFrame checks the layout every page and request shares: the tag at byte 0, the kind at
// byte 1, no flags, a msgp map as metadata, and a length that adds up.
func requireMsgpFrame(t *testing.T, frame []byte, tag, kind byte, name string) (meta, body []byte) {
	t.Helper()
	require.GreaterOrEqual(t, len(frame), framePrefix, name)
	require.Equal(t, tag, frame[0], "%s tag", name)
	require.Equal(t, kind, frame[1], "%s kind at byte 1", name)
	require.Zero(t, frame[2], "%s flags", name)
	gotKind, _, meta, body, err := parseFrame(frame, tag)
	require.NoError(t, err, name)
	require.Equal(t, kind, gotKind, name)
	require.Equal(t, msgp.MapType, msgp.NextType(meta), "%s metadata is a msgp map", name)
	return meta, body
}

// pageFrame frames meta and body the way the encoders do, for tests that forge a page.
func pageFrame(t *testing.T, tag, kind byte, meta msgp.Marshaler, body []byte) []byte {
	t.Helper()
	encoded, err := meta.MarshalMsg(nil)
	require.NoError(t, err)
	frame, err := appendFrame(tag, kind, 0, encoded, len(body), nil)
	require.NoError(t, err)
	return append(frame, body...)
}

func TestIO8PagesAndRequestsRoundTrip(t *testing.T) {
	t.Run("assignment request and its replica wrapper", func(t *testing.T) {
		request := AssignmentRequest{Queue: "q/é", Incarnation: 1<<40 + 3, Session: 1<<33 + 7, Owner: "consumer-1",
			After: 1<<35 + 9, Limit: MaxClaimBatchMessages, Bytes: MaxClaimBatchBytes}
		wire, err := EncodeAssignmentRequest(request)
		require.NoError(t, err)
		require.True(t, IsAssignmentRequest(wire))
		_, body := requireMsgpFrame(t, wire, assignmentRequestTag, kindAssignmentRequest, "request")
		require.Empty(t, body)
		require.Equal(t, len(wire), cap(wire), "the request is one exact allocation")
		got, err := DecodeAssignmentRequest(wire)
		require.NoError(t, err)
		require.Equal(t, request, got)

		coverage := AssignmentCoverage{Term: 8, First: 90, Last: 95}
		replica := EncodeAssignmentReplicaRequest(wire, coverage)
		require.True(t, IsAssignmentReplica(replica))
		require.Equal(t, wire, InlineAssignmentReplicaRequest(replica))
		got, gotCoverage, err := DecodeAssignmentReplicaRequest(replica)
		require.NoError(t, err)
		require.Equal(t, request, got)
		require.Equal(t, coverage, gotCoverage)
	})

	t.Run("inline assignment page", func(t *testing.T) {
		request := AssignmentRequest{Queue: "q", Incarnation: 1, Session: 1, Owner: "o", After: 4, Limit: 4, Bytes: 1 << 20}
		deliveries := []Delivery{
			{MessageID: 11, Attempt: 5, Body: []byte("first")},
			{MessageID: 12, Attempt: 6, Body: []byte("second"), Redelivered: true},
		}
		header := assignmentPageHeader{Through: 6, Count: 2, Ready: 9, DeadLettering: 3}
		encode, size, err := captureInlineAssignmentPage(deliveries, header, nil)
		require.NoError(t, err)
		wire, err := encode()
		require.NoError(t, err)
		require.Equal(t, len(wire), cap(wire))
		_, body := requireMsgpFrame(t, wire, frameTag, kindAssignmentPage, "inline page")
		require.Equal(t, size, len(body))
		got, through, depth, err := DecodeAssignmentPageReady(wire, request)
		require.NoError(t, err)
		require.EqualValues(t, 6, through)
		require.Equal(t, AssignmentDepth{Ready: 9, DeadLettering: 3}, depth)
		require.Len(t, got, 2)
		for i, want := range deliveries {
			require.Equal(t, want.MessageID, got[i].MessageID)
			require.Equal(t, want.Attempt, got[i].Attempt)
			require.Equal(t, want.Redelivered, got[i].Redelivered)
			require.Equal(t, want.Body, got[i].Body)
		}

		code := errorsToCode[ErrEmpty]
		require.NotEmpty(t, code)
		empty := pageFrame(t, frameTag, kindAssignmentPage, &assignmentPageHeader{Through: request.After, Code: code}, nil)
		_, _, _, err = DecodeAssignmentPageReady(empty, request)
		require.ErrorIs(t, err, ErrEmpty, "the page carries its error code")
	})

	t.Run("replica assignment page", func(t *testing.T) {
		request := AssignmentRequest{Queue: "queue", Incarnation: 10, Session: 12, Owner: "owner", After: 4, Limit: 2, Bytes: 128 << 10}
		coverage := AssignmentCoverage{Term: 8, First: 90, Last: 95}
		body := bytes.Repeat([]byte{0xcd}, 64<<10)
		message, err := (journalBodyOrigin{source: missingAssignmentSource{}, offset: 37}).message(9, body)
		require.NoError(t, err)
		cold := message.delivery(5)
		inline := Delivery{MessageID: 12, Attempt: 6, Body: []byte("restored-inline")}
		encode, _, err := captureAssignmentReplica([]Delivery{cold, inline}, assignmentPageHeader{Through: 7, Count: 2, Ready: 2, DeadLettering: 1}, coverage, nil)
		require.NoError(t, err)
		wire, err := encode()
		require.NoError(t, err)
		require.Equal(t, len(wire), cap(wire))
		requireMsgpFrame(t, wire, assignmentReplicaTag, kindAssignmentPage, "replica page")
		require.True(t, IsAssignmentReplica(wire))
		_, _, err = DecodeAssignmentPage(wire, request)
		require.ErrorIs(t, err, ErrInvalidCommand, "the inline decoder refuses the private page")
		page, err := DecodeAssignmentReplicaPage(wire, request, coverage)
		require.NoError(t, err)
		require.Len(t, page.References(), 1)
		out, through, err := page.Materialize(func(_ int, dst []byte) error { copy(dst, body); return nil })
		require.NoError(t, err)
		require.EqualValues(t, 7, through)
		require.Len(t, out, 2)
		require.Equal(t, body, out[0].Body)
		require.Equal(t, inline.Body, out[1].Body)
	})

	t.Run("dead-letter page", func(t *testing.T) {
		transfer := DeadLetterTransfer{ID: 3, Source: "src", Policy: DeadLetterPolicy{Exchange: "dlx", RoutingKey: "k", HasRoutingKey: true},
			Rejected: 99, Remaining: QueueNames{"a", "b"}, Lent: QueueNames{"c"}}
		want := DeadLetterPage{Through: 9, Entries: []DeadLetterPageEntry{
			{DeadLetterTransfer: transfer, Packed: true, Size: 4, Body: []byte("abcd")},
			{DeadLetterTransfer: DeadLetterTransfer{ID: 7, Source: "s"}, Size: 2, Body: []byte("ef")},
		}}
		wire := pageFrame(t, frameTag, kindDeadLetterPage, &want, []byte("abcdef"))
		requireMsgpFrame(t, wire, frameTag, kindDeadLetterPage, "forged page")
		got, err := DecodeDeadLetterPage(wire)
		require.NoError(t, err)
		require.Equal(t, want, got)

		f := newCustodyFix(t, 3, 4<<10, "a", "b")
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: "a"}))
		captured, wireBytes, logical := f.m.CaptureDeadLetterPage(0, 0)
		require.Equal(t, 3*(4<<10), wireBytes)
		require.Equal(t, wireBytes, logical)
		wire, err = captured()
		require.NoError(t, err)
		require.Equal(t, len(wire), cap(wire))
		requireMsgpFrame(t, wire, frameTag, kindDeadLetterPage, "captured page")
		got, err = DecodeDeadLetterPage(wire)
		require.NoError(t, err)
		require.Len(t, got.Entries, 3)
		require.Equal(t, QueueNames{"a", "b"}, got.Entries[0].Remaining)
		require.Equal(t, QueueNames{"a"}, got.Entries[0].Lent)
		for i, entry := range got.Entries {
			require.Equal(t, f.bodies[i], entry.Body)
			require.Equal(t, f.entry(i).DeadLetterTransfer.Policy, entry.Policy)
		}
	})

	t.Run("borrowed-body request and reply", func(t *testing.T) {
		f := newCustodyFix(t, 2, 4<<10, "a", "b")
		require.EqualValues(t, 0b11, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: "a"}, DeadLetterUpdate{ID: f.ids[1], Lend: "b"}))
		items := []BorrowedBodyItem{{DeadLetter: f.ids[0], Queue: "a"}, {DeadLetter: 99, Queue: "a"}, {DeadLetter: f.ids[1], Queue: "b"}}
		request, err := EncodeBorrowedBodyRequest(items)
		require.NoError(t, err)
		require.True(t, IsBorrowedBodyRequest(request))
		_, body := requireMsgpFrame(t, request, borrowedBodyRequestTag, kindBorrowedBodyRequest, "request")
		require.Empty(t, body)
		require.Equal(t, len(request), cap(request))
		decoded, err := decodeBorrowedBodyRequest(request)
		require.NoError(t, err)
		require.Equal(t, items, decoded)

		encode, size, err := f.m.CaptureBorrowedBodies(request)
		require.NoError(t, err)
		reply, err := encode()
		require.NoError(t, err)
		require.Equal(t, len(reply), cap(reply))
		_, body = requireMsgpFrame(t, reply, frameTag, kindBorrowedBodyReply, "reply")
		require.Equal(t, size, len(body))
		got, err := DecodeBorrowedBodies(reply, len(items))
		require.NoError(t, err)
		require.Equal(t, []BorrowedBody{{Found: true, Body: f.bodies[0]}, {}, {Found: true, Body: f.bodies[1]}}, got)
	})

	t.Run("borrow release page", func(t *testing.T) {
		f := newBorrowFix(t)
		envs := purgedOutbox(t, f, 3)
		encode, next := f.m.CaptureBorrowReleasePage(0)
		require.Zero(t, next)
		wire, err := encode()
		require.NoError(t, err)
		require.Equal(t, len(wire), cap(wire))
		_, body := requireMsgpFrame(t, wire, frameTag, kindBorrowReleasePage, "release page")
		require.Empty(t, body)
		got, err := DecodeBorrowReleasePage(wire)
		require.NoError(t, err)
		require.Len(t, got, 3)
		for i, env := range envs {
			require.Equal(t, releaseOf(env), got[i])
		}

		empty, _ := f.m.CaptureBorrowReleasePage(len(f.m.state.BorrowReleases))
		wire, err = empty()
		require.NoError(t, err)
		requireMsgpFrame(t, wire, frameTag, kindBorrowReleasePage, "empty release page")
	})
}

// pageDecoder decodes one frame and reports only whether it was accepted.
type pageDecoder struct {
	name   string
	tag    byte
	kind   byte
	frame  []byte
	decode func([]byte) error
}

func pageDecoders(t *testing.T) []pageDecoder {
	t.Helper()
	request := AssignmentRequest{Queue: "q", Incarnation: 1, Session: 1, Owner: "o", After: 0, Limit: 4, Bytes: 1 << 20}
	coverage := AssignmentCoverage{Term: 8, First: 90, Last: 95}
	assignmentRequest, err := EncodeAssignmentRequest(request)
	require.NoError(t, err)
	inline := pageFrame(t, frameTag, kindAssignmentPage, &assignmentPageHeader{Through: 1, Count: 1},
		append(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, 1), 1), []byte{0, 0, 0, 0, 1, 'x'}...))
	referenced := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, 1), 1)
	referenced = append(binary.BigEndian.AppendUint32(append(referenced, deliveryReferenced), minJournalBodyBytes), make([]byte, assignmentReferenceBytes)...)
	binary.BigEndian.PutUint64(referenced[claimBatchRecordBytes:], 92)
	binary.BigEndian.PutUint64(referenced[claimBatchRecordBytes+8:], 8)
	replica := pageFrame(t, assignmentReplicaTag, kindAssignmentPage, &assignmentPageHeader{Through: 1, Count: 1}, referenced)
	deadLetter := pageFrame(t, frameTag, kindDeadLetterPage, &DeadLetterPage{Through: 1,
		Entries: []DeadLetterPageEntry{{DeadLetterTransfer: DeadLetterTransfer{ID: 1}, Size: 1}}}, []byte("x"))
	bodyRequest, err := EncodeBorrowedBodyRequest([]BorrowedBodyItem{{DeadLetter: 1, Queue: "a"}})
	require.NoError(t, err)
	bodyReply := pageFrame(t, frameTag, kindBorrowedBodyReply, &borrowedBodyReply{Records: []borrowedBodyRecord{{Found: true, Size: 1}}}, []byte("x"))
	release := pageFrame(t, frameTag, kindBorrowReleasePage, &borrowReleasePage{Releases: []BorrowRelease{{Custodian: 1, DeadLetter: 2, Queue: "q", Bytes: 3}}}, nil)
	return []pageDecoder{
		{"assignment request", assignmentRequestTag, kindAssignmentRequest, assignmentRequest,
			func(b []byte) error { _, err := DecodeAssignmentRequest(b); return err }},
		{"inline page", frameTag, kindAssignmentPage, inline,
			func(b []byte) error { _, _, err := DecodeAssignmentPage(b, request); return err }},
		{"replica page", assignmentReplicaTag, kindAssignmentPage, replica,
			func(b []byte) error { _, err := DecodeAssignmentReplicaPage(b, request, coverage); return err }},
		{"dead-letter page", frameTag, kindDeadLetterPage, deadLetter,
			func(b []byte) error { _, err := DecodeDeadLetterPage(b); return err }},
		{"borrowed-body request", borrowedBodyRequestTag, kindBorrowedBodyRequest, bodyRequest,
			func(b []byte) error { _, err := decodeBorrowedBodyRequest(b); return err }},
		{"borrowed-body reply", frameTag, kindBorrowedBodyReply, bodyReply,
			func(b []byte) error { _, err := DecodeBorrowedBodies(b, 1); return err }},
		{"release page", frameTag, kindBorrowReleasePage, release,
			func(b []byte) error { _, err := DecodeBorrowReleasePage(b); return err }},
	}
}

func TestIO8PageKindsAreDistinct(t *testing.T) {
	require.Equal(t, []byte{0xC0, 0xC1, 0xC2, 0xC3, 0xC4, 0xC5, 0xC6},
		[]byte{kindReply, kindAssignmentRequest, kindAssignmentPage, kindDeadLetterPage, kindBorrowedBodyRequest, kindBorrowedBodyReply, kindBorrowReleasePage})
	tags := []byte{frameTag, assignmentRequestTag, assignmentReplicaTag, borrowedBodyRequestTag}
	for _, c := range pageDecoders(t) {
		requireMsgpFrame(t, c.frame, c.tag, c.kind, c.name)
		require.NoError(t, c.decode(c.frame), c.name)
		for kind := byte(0xBF); kind <= 0xC7; kind++ {
			if kind == c.kind {
				continue
			}
			other := bytes.Clone(c.frame)
			other[1] = kind
			require.ErrorIs(t, c.decode(other), ErrInvalidCommand, "%s as kind %#x", c.name, kind)
		}
		for _, tag := range tags {
			if tag == c.tag {
				continue
			}
			other := bytes.Clone(c.frame)
			other[0] = tag
			require.ErrorIs(t, c.decode(other), ErrInvalidCommand, "%s under tag %#x", c.name, tag)
		}
		for _, flags := range []byte{flagPacked, flagAutoAssign, 0x80} {
			require.ErrorIs(t, c.decode(withFlags(c.frame, flags)), ErrInvalidCommand, "%s with flags %#x", c.name, flags)
		}
	}
}

func TestIO8PageMetaCapFitsMaximalValid(t *testing.T) {
	// One bound for every page kind but the dead-letter page: the Msgsize of the largest
	// value each validator admits.
	maxName := maximalName(1024, 'q')
	request := AssignmentRequest{Queue: maxName, Incarnation: ^QueueID(0), Session: ^SessionID(0), Owner: maximalName(128, 'o'),
		After: ^AttemptID(0), Limit: ^uint32(0), Bytes: ^uint32(0)}
	require.LessOrEqual(t, request.Msgsize(), metaCap(kindAssignmentRequest))
	header := assignmentPageHeader{Through: ^AttemptID(0), Count: ^uint32(0), Code: maximalName(64, 'c'), Ready: ^uint64(0), DeadLettering: ^uint64(0)}
	require.LessOrEqual(t, header.Msgsize(), metaCap(kindAssignmentPage))
	items := make([]BorrowedBodyItem, MaxBorrowedBodyItems)
	records := make([]borrowedBodyRecord, MaxBorrowedBodyItems)
	for i := range items {
		items[i] = BorrowedBodyItem{DeadLetter: ^uint64(0), Queue: maxName}
		records[i] = borrowedBodyRecord{Found: true, Size: maxMessageBytes}
	}
	require.LessOrEqual(t, (&borrowedBodyRequest{Items: items}).Msgsize(), metaCap(kindBorrowedBodyRequest))
	require.LessOrEqual(t, (&borrowedBodyReply{Records: records}).Msgsize(), metaCap(kindBorrowedBodyReply))
	releases := make([]BorrowRelease, MaxClearBorrowReleases)
	for i := range releases {
		releases[i] = BorrowRelease{Custodian: ^uint64(0), DeadLetter: ^uint64(0), Queue: maxName, Bytes: ^uint32(0)}
	}
	require.LessOrEqual(t, (&borrowReleasePage{Releases: releases}).Msgsize(), metaCap(kindBorrowReleasePage))

	// The dead-letter page: 32 entries that share the largest plan a shard holds, 4 MiB of names
	// of 1 KiB split between Remaining and Lent, with the longest source and policy each.
	var remaining, lent QueueNames
	size := uint64(0)
	for i := 0; ; i++ {
		name := fmt.Sprintf("%04d", i) + maximalName(1020, 'n')
		if size+2*uint64(8+len(name)) > maxDeadLetterPlanBytes {
			break
		}
		remaining, lent = append(remaining, name), append(lent, name)
		size += 2 * uint64(8+len(name))
	}
	require.Greater(t, len(remaining), 1500)
	policy := DeadLetterPolicy{Exchange: maximalName(255, 'e'), RoutingKey: maximalName(255, 'k'), HasRoutingKey: true}
	page := DeadLetterPage{Through: ^uint64(0)}
	for i := range maxDeadLetterPageMessages {
		entry := DeadLetterPageEntry{
			DeadLetterTransfer: DeadLetterTransfer{ID: uint64(i + 1), Source: maxName, Policy: policy, Rejected: -1 << 63},
			Packed:             true, Size: 1,
		}
		if i == 0 {
			entry.Remaining, entry.Lent = remaining, lent
		}
		page.Entries = append(page.Entries, entry)
	}
	wire := pageFrame(t, frameTag, kindDeadLetterPage, &page, bytes.Repeat([]byte{1}, maxDeadLetterPageMessages))
	require.LessOrEqual(t, int(binary.BigEndian.Uint32(wire[3:7])), metaCap(kindDeadLetterPage))
	got, err := DecodeDeadLetterPage(wire)
	require.NoError(t, err)
	require.Len(t, got.Entries, maxDeadLetterPageMessages)
	require.Equal(t, remaining, got.Entries[0].Remaining)

	// A frame at its kind's cap parses and one byte over is refused, for every page kind.
	for _, c := range pageDecoders(t) {
		forged := func(metaLen int) []byte {
			frame := make([]byte, framePrefix+metaLen)
			frame[0], frame[1] = c.tag, c.kind
			binary.BigEndian.PutUint32(frame[3:7], uint32(metaLen))
			return frame
		}
		_, _, _, _, err := parseFrame(forged(metaCap(c.kind)), c.tag)
		require.NoError(t, err, "%s at its cap", c.name)
		require.ErrorIs(t, c.decode(forged(metaCap(c.kind)+1)), ErrInvalidCommand, "%s one byte over its cap", c.name)
	}
}
