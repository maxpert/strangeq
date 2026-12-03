package clusterproposal

import "io"

// SpanHold is N local holds on the journal span [Start, End).
type SpanHold struct {
	Start, End int64
	N          uint32
}

// SpanHolds keeps journal spans readable for a group's state machine. Holds are
// local: they never change replicated state or replies.
type SpanHolds interface {
	// RetainSpan takes n holds on [start, end). It changes nothing when it fails.
	RetainSpan(start, end int64, n uint32) error
	// ReleaseSpans drops every hold listed. Releasing a hold never taken panics.
	ReleaseSpans([]SpanHold)
	// SpanReader reads the node's journal at absolute offsets. A read is only
	// valid inside a held span.
	SpanReader() io.ReaderAt
}
