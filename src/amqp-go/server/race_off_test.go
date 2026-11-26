//go:build !race

package server

// raceEnabled reports whether this test binary was built with -race. See
// race_on_test.go.
const raceEnabled = false
