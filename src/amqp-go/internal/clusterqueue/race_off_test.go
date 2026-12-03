//go:build !race

package clusterqueue

// raceEnabled reports whether this test binary was built with -race. The race
// runtime allocates for its own bookkeeping, so absolute allocation counts
// measured without the detector don't hold under it.
const raceEnabled = false
