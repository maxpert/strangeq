//go:build race

package main

// mqRaceEnabled reports whether this test binary was built with -race.
//
// It exists because the race detector changes what the multi-queue liveness
// numbers mean, not merely how large they are, see the header of
// multiqueue_liveness_predicate_test.go. CI runs -race and only -race, so this
// constant selects the predicate CI actually evaluates.
const mqRaceEnabled = true
