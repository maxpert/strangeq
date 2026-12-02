package clusterproposal

// Class is what a replicated command does to journal space. Under journal
// pressure each class is admitted up to its own line, and the lines are
// ordered AddsBody < Bounded < Free, so commands that add message bodies can
// never take the room that dead-letter moves and acks need.
type Class uint8

const (
	// AddsBody adds message bodies: publishes and dead-letter copies. It is
	// the zero value, so input nobody classified is refused first.
	AddsBody Class = iota
	// Bounded adds a small record and frees nothing by itself: a by-reference
	// dead-letter move, a borrowed envelope, a fence.
	Bounded
	// Free adds at most a small record and leads to freed space: acks,
	// settles, claims, session and dead-letter bookkeeping.
	Free
)
