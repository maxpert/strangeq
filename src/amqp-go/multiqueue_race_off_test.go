//go:build !race

package main

// mqRaceEnabled reports whether this test binary was built with -race.
// See multiqueue_race_on_test.go for why the distinction is load-bearing.
const mqRaceEnabled = false
