//go:build race

package clusterraft

// journalClosureVerify makes every closure memo hit recompute in full and
// panic on a difference. Race builds only: every test tier runs -race.
const journalClosureVerify = true
