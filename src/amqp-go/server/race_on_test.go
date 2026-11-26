//go:build race

package server

// raceEnabled reports whether this test binary was built with -race. Timing
// budgets measured without the detector don't hold under it.
const raceEnabled = true
