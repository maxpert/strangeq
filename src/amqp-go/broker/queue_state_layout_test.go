package broker

import (
	"testing"
	"unsafe"
)

// TestQueueStateLayoutUnchanged pins the offsets of QueueState's dispatch-plane
// hot fields, following the precedent in protocol/consumer_layout_test.go and
// storage/segment_layout_test.go: when a hot struct is edited, pin its layout
// so a later insertion cannot silently move a hot field without a test going
// fail.
//
// This is the testable form of the zero-regression claim: TagBand
// (broker/queue_dispatch.go) is a method, not a field: it reads ordinalBase
// (already present) and derives its upper bound from the existing SeqMask
// constant, so purge incarnations add no field to QueueState.
// Values were measured on darwin/arm64 and pin the struct layout, not the
// compiler. They do not depend on the Go version.
func TestQueueStateLayoutUnchanged(t *testing.T) {
	var qs QueueState

	for _, tc := range []struct {
		name string
		got  uintptr
		want uintptr
	}{
		{"ordinalBase", unsafe.Offsetof(qs.ordinalBase), 0},
		{"nextSeq", unsafe.Offsetof(qs.nextSeq), 8},
		{"tail", unsafe.Offsetof(qs.tail), 16},
		{"head", unsafe.Offsetof(qs.head), 24},
		{"waiting", unsafe.Offsetof(qs.waiting), 32},
		{"inflight", unsafe.Offsetof(qs.inflight), 40},
		{"closed", unsafe.Offsetof(qs.closed), 136},
	} {
		if tc.got != tc.want {
			t.Errorf("QueueState.%s offset = %d, want %d; a field was inserted or reordered "+
				"above a dispatch-plane hot field; re-derive this pin before changing it", tc.name, tc.got, tc.want)
		}
	}

	// appended the reject-publish reservation fields (pendingCount,
	// pendingBytes, frontierResv) after frontierMax, so every hot-field offset
	// above is unchanged and only the struct size grew (264 → measured).
	//
	// The diagnostic maxBacklogSeen atomic was appended after
	// frontierResv for the same reason: a pure end-of-struct append keeps every
	// pinned hot-field offset above unchanged and only grows the size again
	// (288 → 296). Neither append reordered a hot field; the offset pins above
	// are therefore still the load-bearing assertion, and only the size moved.
	//
	// A hot-path change removed the dead minAckCursor field (nothing
	// read it: Depth() is waiting+inflight). That shifts every field after it
	// down by one uint64, waiting 40 → 32, inflight 48 → 40, closed 144 → 136,
	// and shrinks the struct 296 → 288. Re-derived here.
	const wantSize = 288
	if got := unsafe.Sizeof(qs); got != wantSize {
		t.Errorf("unsafe.Sizeof(QueueState) = %d, want %d; the maxBacklogSeen "+
			"field is appended at the END of the struct; hot-field offsets are unchanged, "+
			"so re-derive this pin only if you changed the struct", got, wantSize)
	}
}
